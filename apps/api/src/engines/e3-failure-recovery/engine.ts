/**
 * Engine E3 — Failure Recovery Engine
 *
 * Handles task failures, worker failures, retry eligibility,
 * recovery decisions, backoff policies, and re-queue coordination.
 *
 * E3 does NOT:
 * - Manage heartbeats (E2's job)
 * - Modify E1's queue tables directly (uses E1 service interface)
 * - Maintain authoritative task status (E4's job)
 *
 * E3 DOES:
 * - Evaluate retry eligibility
 * - Calculate exponential backoff
 * - Coordinate re-queue with E1
 * - Update task status via E4
 * - Persist recovery decisions durably
 * - Prevent duplicate recovery processing
 */

import { v4 as uuidv4 } from 'uuid';
import { prisma } from '../../database/prisma.js';
import { loggers } from '../../database/logger.js';
import { config } from '../../config/index.js';
import { e1Engine } from '../e1-job-queue/engine.js';
import { e4Engine } from '../e4-result-status/engine.js';
import type {
  TaskAttemptFailedEvent,
  WorkerUnavailableEvent,
  RecoveryResult,
  RecoveryOutcome,
  FailureDetails,
} from '../../../../../packages/shared/src/types/index.js';

const log = loggers.e3;

// Non-retryable error codes (safe defaults)
const NON_RETRYABLE_CODES = new Set([
  'INVALID_INPUT',
  'VALIDATION_ERROR',
  'UNSUPPORTED_OPERATION',
  'AUTHORIZATION_FAILED',
]);

// Always-retryable error codes
const RETRYABLE_CODES = new Set([
  'EXECUTION_TIMEOUT',
  'WORKER_CRASH',
  'NETWORK_ERROR',
  'LEASE_EXPIRED',
  'CONNECTION_RESET',
]);

export class E3FailureRecoveryEngine {
  /**
   * Handle a task attempt failure.
   * This is the primary recovery workflow.
   */
  async handleTaskFailure(event: TaskAttemptFailedEvent): Promise<RecoveryResult> {
    log.info(
      { task_id: event.task_id, attempt_number: event.attempt_number, failure_code: event.failure.code, event_id: event.event_id, operation: 'handleTaskFailure' },
      `Recovery processing: task ${event.task_id} attempt ${event.attempt_number} (${event.failure.code})`
    );

    // 1. Check event deduplication
    const duplicate = await this._checkEventDuplicate(event.event_id, 'task.attempt_failed', event.task_id);
    if (duplicate) {
      log.info({ event_id: event.event_id, task_id: event.task_id, operation: 'handleTaskFailure', outcome: 'duplicate_event' },
        `Duplicate event ignored: ${event.event_id}`);
      return {
        recovery_id: `dup-${event.event_id}`,
        task_id: event.task_id,
        outcome: 'DUPLICATE_EVENT',
        failed_attempt: event.attempt_number,
        reason: 'Duplicate event',
        correlation_id: event.correlation_id,
      };
    }

    // 2. Check recovery idempotency (task + attempt)
    const recoveryKey = `recovery-${event.task_id}-${event.attempt_number}`;
    const existingRecovery = await prisma.recoveryRecord.findFirst({
      where: {
        taskId: event.task_id,
        failedAttempt: event.attempt_number,
        state: { in: ['COMMITTED', 'PROCESSING'] },
      },
    });

    if (existingRecovery) {
      log.info({ task_id: event.task_id, recovery_id: existingRecovery.id, operation: 'handleTaskFailure', outcome: 'duplicate_recovery' },
        `Recovery already processed for attempt ${event.attempt_number}`);
      return this._recoveryRecordToResult(existingRecovery);
    }

    // 3. Create pending recovery record
    const recoveryId = `rec-${uuidv4()}`;
    const idempotencyKey = recoveryKey;

    await prisma.recoveryRecord.create({
      data: {
        id: recoveryId,
        eventId: event.event_id,
        taskId: event.task_id,
        workerId: event.worker_id,
        assignmentId: event.assignment_id,
        failedAttempt: event.attempt_number,
        idempotencyKey,
        state: 'PENDING',
        failureCode: event.failure.code,
        failureMessage: event.failure.message,
        retryable: event.failure.retryable,
        correlationId: event.correlation_id,
      },
    });

    try {
      // 4. Mark event as processed (deduplication)
      await this._markEventProcessed(event.event_id, 'task.attempt_failed', event.task_id);

      // 5. Get authoritative task status from E4
      const taskStatus = await e4Engine.getTaskStatus(event.task_id);

      if (!taskStatus) {
        await this._commitRecovery(recoveryId, 'SKIPPED_INELIGIBLE', null, 'Task not found in E4');
        return {
          recovery_id: recoveryId,
          task_id: event.task_id,
          outcome: 'SKIPPED_INELIGIBLE',
          failed_attempt: event.attempt_number,
          reason: 'Task not found',
          correlation_id: event.correlation_id,
        };
      }

      // 6. Skip already completed or terminally failed tasks
      if (taskStatus.status === 'COMPLETED') {
        await this._commitRecovery(recoveryId, 'ALREADY_COMPLETED', null, 'Task already completed');
        return {
          recovery_id: recoveryId,
          task_id: event.task_id,
          outcome: 'ALREADY_COMPLETED',
          failed_attempt: event.attempt_number,
          reason: 'Task already completed before recovery processed',
          correlation_id: event.correlation_id,
        };
      }

      // 7. Record the failed attempt in E4 (if not already recorded)
      if (event.assignment_id) {
        try {
          await e4Engine.recordTaskFailure({
            task_id: event.task_id,
            assignment_id: event.assignment_id,
            attempt_number: event.attempt_number,
            worker_id: event.worker_id ?? 'unknown',
            failure: event.failure,
            started_at: new Date(event.occurred_at),
          });
        } catch (err) {
          log.warn({ task_id: event.task_id, error: err }, 'Could not record failure attempt in E4 (may already be recorded)');
        }
      }

      // 8. Evaluate retry eligibility
      const retryDecision = this._evaluateRetry(
        event.attempt_number,
        event.failure,
        new Date(event.occurred_at)
      );

      log.info(
        { task_id: event.task_id, should_retry: retryDecision.shouldRetry, reason: retryDecision.reason, operation: 'evaluateRetry' },
        `Retry decision for ${event.task_id}: ${retryDecision.shouldRetry ? `RETRY attempt ${retryDecision.nextAttempt}` : 'TERMINAL'}`
      );

      // Update recovery record with decision
      await prisma.recoveryRecord.update({
        where: { id: recoveryId },
        data: {
          state: 'PROCESSING',
          nextAttempt: retryDecision.nextAttempt,
          delayMs: retryDecision.delayMs,
          availableAt: retryDecision.availableAt,
        },
      });

      if (!retryDecision.shouldRetry) {
        // 9a. Terminal failure — tell E4 to mark task as FAILED
        await e4Engine.updateTaskStatus({
          task_id: event.task_id,
          status: 'FAILED',
          failure_reason: retryDecision.reason,
        });

        await this._commitRecovery(recoveryId, 'TERMINAL_FAILURE', null, retryDecision.reason);

        log.warn(
          { task_id: event.task_id, attempt_number: event.attempt_number, operation: 'handleTaskFailure', outcome: 'terminal_failure' },
          `Task permanently failed: ${event.task_id} — ${retryDecision.reason}`
        );

        return {
          recovery_id: recoveryId,
          task_id: event.task_id,
          outcome: 'TERMINAL_FAILURE',
          failed_attempt: event.attempt_number,
          reason: retryDecision.reason,
          correlation_id: event.correlation_id,
        };
      }

      // 9b. Request re-queue through E1
      const requeueIdempotencyKey = `requeue-${event.task_id}-${retryDecision.nextAttempt}-${recoveryId}`;
      const requeueResponse = await e1Engine.requeueTask({
        task_id: event.task_id,
        attempt_number: retryDecision.nextAttempt!,
        available_at: retryDecision.availableAt!.toISOString(),
        idempotency_key: requeueIdempotencyKey,
        reason: retryDecision.reason,
        correlation_id: event.correlation_id ?? `corr-${event.task_id}`,
      });

      if (!requeueResponse.accepted && !requeueResponse.duplicate) {
        await this._commitRecovery(recoveryId, 'RECOVERY_ERROR', retryDecision.nextAttempt, 'E1 rejected re-queue');
        throw new Error(`E1 rejected re-queue for task ${event.task_id}`);
      }

      // 10. Update E4 task status to WAITING (re-queued for retry)
      await e4Engine.updateTaskStatus({
        task_id: event.task_id,
        status: 'WAITING',
        next_attempt: retryDecision.nextAttempt ?? undefined,
      });

      await this._commitRecovery(recoveryId, 'REQUEUED', retryDecision.nextAttempt, retryDecision.reason);

      log.info(
        {
          task_id: event.task_id,
          next_attempt: retryDecision.nextAttempt,
          delay_ms: retryDecision.delayMs,
          available_at: retryDecision.availableAt,
          operation: 'handleTaskFailure',
          outcome: 'requeued',
        },
        `Task re-queued: ${event.task_id} → attempt ${retryDecision.nextAttempt} (delay ${retryDecision.delayMs}ms)`
      );

      return {
        recovery_id: recoveryId,
        task_id: event.task_id,
        outcome: 'REQUEUED',
        failed_attempt: event.attempt_number,
        next_attempt: retryDecision.nextAttempt ?? undefined,
        delay_ms: retryDecision.delayMs,
        available_at: retryDecision.availableAt?.toISOString(),
        reason: retryDecision.reason,
        correlation_id: event.correlation_id,
      };
    } catch (err) {
      // Update recovery record with error
      await prisma.recoveryRecord.update({
        where: { id: recoveryId },
        data: {
          state: 'FAILED',
          lastError: String(err),
        },
      });

      log.error(
        { task_id: event.task_id, error: err, operation: 'handleTaskFailure', outcome: 'error' },
        `Recovery error for task ${event.task_id}: ${err}`
      );

      return {
        recovery_id: recoveryId,
        task_id: event.task_id,
        outcome: 'RECOVERY_ERROR',
        failed_attempt: event.attempt_number,
        reason: `Recovery error: ${err}`,
        correlation_id: event.correlation_id,
      };
    }
  }

  /**
   * Handle a worker becoming unavailable.
   * Find all active tasks on that worker and attempt recovery.
   */
  async handleWorkerUnavailable(event: WorkerUnavailableEvent): Promise<RecoveryResult[]> {
    log.warn(
      { worker_id: event.worker_id, reason: event.reason, event_id: event.event_id, operation: 'handleWorkerUnavailable' },
      `Worker unavailable: ${event.worker_id} (${event.reason})`
    );

    // Deduplication check
    const duplicate = await this._checkEventDuplicate(event.event_id, 'worker.unavailable', undefined, event.worker_id);
    if (duplicate) {
      log.info({ event_id: event.event_id, worker_id: event.worker_id, operation: 'handleWorkerUnavailable', outcome: 'duplicate_event' },
        `Duplicate worker-unavailable event ignored`);
      return [];
    }

    await this._markEventProcessed(event.event_id, 'worker.unavailable', undefined, event.worker_id);

    // Get active tasks from E1
    const activeTasks = await e1Engine.getActiveTasksForWorker(event.worker_id);

    if (activeTasks.length === 0) {
      log.info({ worker_id: event.worker_id, operation: 'handleWorkerUnavailable', outcome: 'no_tasks' },
        `No active tasks for unavailable worker: ${event.worker_id}`);
      return [];
    }

    log.info({ worker_id: event.worker_id, task_count: activeTasks.length, operation: 'handleWorkerUnavailable' },
      `Found ${activeTasks.length} tasks to recover for worker ${event.worker_id}`);

    const results: RecoveryResult[] = [];

    for (const activeTask of activeTasks) {
      // Synthesize a task.attempt_failed event for each affected task
      const failureEvent: TaskAttemptFailedEvent = {
        event_id: `evt-crash-${event.worker_id}-${activeTask.task_id}-${activeTask.attempt_number}-${Date.now()}`,
        event_type: 'task.attempt_failed',
        task_id: activeTask.task_id,
        worker_id: event.worker_id,
        assignment_id: activeTask.assignment_id,
        attempt_number: activeTask.attempt_number,
        failure: {
          code: 'WORKER_CRASH',
          message: `Worker ${event.worker_id} became unavailable: ${event.reason}`,
          retryable: true,
        },
        occurred_at: event.occurred_at,
        correlation_id: event.correlation_id,
      };

      const result = await this.handleTaskFailure(failureEvent);
      results.push(result);
    }

    return results;
  }

  /**
   * Evaluate whether a failed task should be retried.
   */
  private _evaluateRetry(
    failedAttempt: number,
    failure: FailureDetails,
    now: Date
  ): {
    shouldRetry: boolean;
    nextAttempt: number | null;
    delayMs: number;
    availableAt: Date | null;
    reason: string;
  } {
    const maxAttempts = config.recovery.maxAttempts;

    // Check if failure is retryable
    if (failure.retryable === false || NON_RETRYABLE_CODES.has(failure.code)) {
      return {
        shouldRetry: false,
        nextAttempt: null,
        delayMs: 0,
        availableAt: null,
        reason: `NON_RETRYABLE: ${failure.code} — ${failure.message}`,
      };
    }

    // Check attempt limit
    const nextAttempt = failedAttempt + 1;
    if (nextAttempt > maxAttempts) {
      return {
        shouldRetry: false,
        nextAttempt: null,
        delayMs: 0,
        availableAt: null,
        reason: `MAX_ATTEMPTS_EXCEEDED: ${failedAttempt} of ${maxAttempts} attempts used`,
      };
    }

    // Calculate exponential backoff
    const exponent = failedAttempt - 1;
    const baseDelay = config.recovery.initialBackoffMs * Math.pow(config.recovery.backoffMultiplier, exponent);
    const cappedDelay = Math.min(baseDelay, config.recovery.maxBackoffMs);

    // Optional jitter
    let finalDelay = cappedDelay;
    if (config.recovery.enableJitter) {
      const jitterFactor = (Math.random() * 2 - 1) * 0.1; // ±10%
      finalDelay = Math.max(0, cappedDelay * (1 + jitterFactor));
    }

    const delayMs = Math.round(finalDelay);
    const availableAt = new Date(now.getTime() + delayMs);

    return {
      shouldRetry: true,
      nextAttempt,
      delayMs,
      availableAt,
      reason: `RETRYABLE: ${failure.code} — Scheduling attempt ${nextAttempt}/${maxAttempts} in ${delayMs}ms`,
    };
  }

  /**
   * Resume pending recoveries after a process restart.
   */
  async resumePendingRecoveries(): Promise<number> {
    const pending = await prisma.recoveryRecord.findMany({
      where: { state: { in: ['PENDING', 'PROCESSING'] } },
    });

    if (pending.length === 0) return 0;

    log.info({ count: pending.length, operation: 'resumePendingRecoveries' },
      `Resuming ${pending.length} pending recovery operations from previous session`);

    let resumed = 0;
    for (const record of pending) {
      try {
        const taskStatus = await e4Engine.getTaskStatus(record.taskId);
        if (taskStatus?.status === 'COMPLETED') {
          await this._commitRecovery(record.id, 'ALREADY_COMPLETED', null, 'Task completed during downtime');
        } else if (taskStatus?.status === 'FAILED') {
          await this._commitRecovery(record.id, 'SKIPPED_INELIGIBLE', null, 'Task terminally failed during downtime');
        } else {
          // Mark as reconciled — will be reprocessed on next failure event
          await prisma.recoveryRecord.update({
            where: { id: record.id },
            data: { state: 'FAILED', lastError: 'Orphaned during restart — marked for manual review' },
          });
        }
        resumed++;
      } catch (err) {
        log.error({ recovery_id: record.id, error: err }, `Failed to resume recovery ${record.id}`);
      }
    }

    return resumed;
  }

  /**
   * Get recovery history for dashboard.
   */
  async getRecoveryHistory(limit = 100): Promise<any[]> {
    const records = await prisma.recoveryRecord.findMany({
      orderBy: { createdAt: 'desc' },
      take: limit,
    });

    return records.map((r) => ({
      recovery_id: r.id,
      task_id: r.taskId,
      worker_id: r.workerId,
      assignment_id: r.assignmentId,
      failed_attempt: r.failedAttempt,
      next_attempt: r.nextAttempt,
      delay_ms: r.delayMs,
      available_at: r.availableAt?.toISOString(),
      failure_code: r.failureCode,
      failure_message: r.failureMessage,
      retryable: r.retryable,
      outcome: r.outcome,
      state: r.state,
      reason: r.reason,
      correlation_id: r.correlationId,
      processed_at: r.processedAt?.toISOString(),
      created_at: r.createdAt.toISOString(),
    }));
  }

  /**
   * Get recovery info for a specific task.
   */
  async getTaskRecovery(taskId: string): Promise<any[]> {
    const records = await prisma.recoveryRecord.findMany({
      where: { taskId },
      orderBy: { createdAt: 'asc' },
    });

    return records.map((r) => ({
      recovery_id: r.id,
      task_id: r.taskId,
      failed_attempt: r.failedAttempt,
      next_attempt: r.nextAttempt,
      delay_ms: r.delayMs,
      available_at: r.availableAt?.toISOString(),
      failure_code: r.failureCode,
      outcome: r.outcome,
      state: r.state,
      reason: r.reason,
      created_at: r.createdAt.toISOString(),
    }));
  }

  /**
   * Get recovery metrics for dashboard.
   */
  async getRecoveryStats(): Promise<{
    total_recoveries: number;
    total_retries: number;
    terminal_failures: number;
    pending: number;
  }> {
    const counts = await prisma.recoveryRecord.groupBy({
      by: ['outcome'],
      _count: { id: true },
    });

    const stateCounts = await prisma.recoveryRecord.groupBy({
      by: ['state'],
      _count: { id: true },
    });

    const outcomeMap: Record<string, number> = {};
    for (const row of counts) {
      if (row.outcome) outcomeMap[row.outcome] = row._count.id;
    }

    const stateMap: Record<string, number> = {};
    for (const row of stateCounts) {
      stateMap[row.state] = row._count.id;
    }

    return {
      total_recoveries: Object.values(outcomeMap).reduce((a, b) => a + b, 0),
      total_retries: outcomeMap['REQUEUED'] ?? 0,
      terminal_failures: outcomeMap['TERMINAL_FAILURE'] ?? 0,
      pending: (stateMap['PENDING'] ?? 0) + (stateMap['PROCESSING'] ?? 0),
    };
  }

  private async _checkEventDuplicate(
    eventId: string,
    eventType: string,
    taskId?: string,
    workerId?: string
  ): Promise<boolean> {
    const existing = await prisma.recoveryEventInbox.findUnique({ where: { eventId } });
    return existing !== null;
  }

  private async _markEventProcessed(
    eventId: string,
    eventType: string,
    taskId?: string,
    workerId?: string
  ): Promise<void> {
    await prisma.recoveryEventInbox.upsert({
      where: { eventId },
      create: { eventId, eventType, taskId, workerId, processed: true },
      update: { processed: true },
    });
  }

  private async _commitRecovery(
    recoveryId: string,
    outcome: RecoveryOutcome,
    nextAttempt: number | null,
    reason: string
  ): Promise<void> {
    await prisma.recoveryRecord.update({
      where: { id: recoveryId },
      data: {
        outcome: outcome as any,
        state: 'COMMITTED',
        nextAttempt,
        reason,
        processedAt: new Date(),
      },
    });

    // Write to audit history
    const record = await prisma.recoveryRecord.findUnique({ where: { id: recoveryId } });
    if (record) {
      await prisma.recoveryHistory.create({
        data: {
          recoveryId,
          taskId: record.taskId,
          workerId: record.workerId,
          failedAttempt: record.failedAttempt,
          outcome,
          reason,
          correlationId: record.correlationId,
        },
      });
    }
  }

  private _recoveryRecordToResult(record: any): RecoveryResult {
    return {
      recovery_id: record.id,
      task_id: record.taskId,
      outcome: (record.outcome ?? 'RECOVERY_ERROR') as RecoveryOutcome,
      failed_attempt: record.failedAttempt,
      next_attempt: record.nextAttempt ?? undefined,
      delay_ms: record.delayMs ?? undefined,
      available_at: record.availableAt?.toISOString(),
      reason: record.reason ?? '',
      correlation_id: record.correlationId ?? undefined,
    };
  }

  /**
   * Process outbox events (for lease-expired notifications from E1).
   */
  async processOutboxEvents(): Promise<void> {
    const events = await prisma.outboxEvent.findMany({
      where: { status: 'PENDING', eventType: 'task.attempt_failed' },
      take: 10,
      orderBy: { createdAt: 'asc' },
    });

    for (const event of events) {
      try {
        await prisma.outboxEvent.update({
          where: { id: event.id },
          data: { status: 'PROCESSING', attempts: { increment: 1 } },
        });

        const payload = event.payload as unknown as TaskAttemptFailedEvent;
        await this.handleTaskFailure(payload);

        await prisma.outboxEvent.update({
          where: { id: event.id },
          data: { status: 'PUBLISHED', processedAt: new Date() },
        });
      } catch (err) {
        log.error({ event_id: event.id, error: err, operation: 'processOutboxEvents' },
          `Failed to process outbox event ${event.id}: ${err}`);

        await prisma.outboxEvent.update({
          where: { id: event.id },
          data: {
            status: event.attempts >= 3 ? 'FAILED' : 'PENDING',
            error: String(err),
          },
        });
      }
    }
  }

  /**
   * Start the outbox processor.
   */
  startOutboxProcessor(): ReturnType<typeof setInterval> {
    return setInterval(async () => {
      await this.processOutboxEvents().catch((err) => {
        log.error({ error: err, operation: 'outboxProcessor' }, `Outbox processor error: ${err}`);
      });
    }, 2000);
  }
}

// Singleton instance
export const e3Engine = new E3FailureRecoveryEngine();
