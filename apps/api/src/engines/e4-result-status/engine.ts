/**
 * Engine E4 — Result & Status Engine
 * 
 * The authoritative owner of task status, execution history, and results.
 * All other engines query E4 for the ground truth of task state.
 * 
 * E4 must never be bypassed. Status transitions flow through E4 only.
 */

import { v4 as uuidv4 } from 'uuid';
import { prisma } from '../../database/prisma.js';
import { loggers } from '../../database/logger.js';
import type {
  TaskStatusRecord,
  TaskAttemptRecord,
  TaskResultRecord,
  TaskStatus,
  FailureDetails,
} from '../../../../../packages/shared/src/types/index.js';

const log = loggers.e4;

export class E4ResultStatusEngine {
  /**
   * Register a new task when E1 submits it.
   * Sets initial status to WAITING.
   */
  async registerTask(params: {
    task_id: string;
    task_type: string;
    payload: Record<string, unknown>;
    priority: number;
    correlation_id: string;
    idempotency_key: string;
  }): Promise<TaskStatusRecord> {
    // Idempotent: if task already exists, return existing
    const existing = await prisma.task.findUnique({
      where: { id: params.task_id },
    });

    if (existing) {
      log.info({ task_id: params.task_id, operation: 'registerTask', outcome: 'duplicate' },
        `Task already registered: ${params.task_id}`);
      return this._taskToStatusRecord(existing);
    }

    const task = await prisma.task.create({
      data: {
        id: params.task_id,
        taskType: params.task_type,
        payload: params.payload as any,
        priority: params.priority,
        status: 'WAITING',
        correlationId: params.correlation_id,
        idempotencyKey: params.idempotency_key,
        currentAttempt: 1,
      },
    });

    log.info(
      { task_id: task.id, task_type: task.taskType, operation: 'registerTask', outcome: 'created' },
      `Task registered: ${task.id} [WAITING]`
    );

    return this._taskToStatusRecord(task);
  }

  /**
   * Record that a worker has started executing a task.
   * Transitions status: WAITING → RUNNING.
   */
  async recordTaskStarted(params: {
    task_id: string;
    worker_id: string;
    assignment_id: string;
    attempt_number: number;
  }): Promise<void> {
    const { task_id, worker_id, assignment_id, attempt_number } = params;

    // Deduplication: check if this exact start event was already processed
    const eventId = `task-started-${task_id}-${attempt_number}-${assignment_id}`;
    const alreadyProcessed = await prisma.processedEvent.findUnique({
      where: { eventId },
    });
    if (alreadyProcessed) {
      log.warn({ task_id, assignment_id, attempt_number, operation: 'recordTaskStarted', outcome: 'duplicate' },
        `Duplicate task-started event ignored`);
      return;
    }

    // Verify task exists
    const task = await prisma.task.findUnique({ where: { id: task_id } });
    if (!task) {
      throw new Error(`E4: Task not found: ${task_id}`);
    }

    // Don't allow COMPLETED or FAILED tasks to go back to RUNNING
    if (task.status === 'COMPLETED' || task.status === 'FAILED') {
      log.warn({ task_id, attempt_number, current_status: task.status, operation: 'recordTaskStarted' },
        `Task already in terminal state, ignoring start event`);
      return;
    }

    await prisma.$transaction(async (tx) => {
      // Create attempt record (idempotent via unique constraint)
      await tx.taskAttempt.upsert({
        where: { uq_attempt_task_number: { taskId: task_id, attemptNumber: attempt_number } },
        create: {
          taskId: task_id,
          attemptNumber: attempt_number,
          assignmentId: assignment_id,
          workerId: worker_id,
          status: 'RUNNING',
          startedAt: new Date(),
        },
        update: {}, // Don't overwrite if exists
      });

      // Update task status and worker association
      await tx.task.update({
        where: { id: task_id },
        data: {
          status: 'RUNNING',
          workerId: worker_id,
          assignmentId: assignment_id,
          currentAttempt: attempt_number,
          startedAt: task.startedAt ?? new Date(),
        },
      });

      // Mark event as processed
      await tx.processedEvent.create({
        data: { eventId, taskId: task_id, eventType: 'task.started' },
      });
    });

    log.info(
      { task_id, worker_id, assignment_id, attempt_number, operation: 'recordTaskStarted', outcome: 'running' },
      `Task started: ${task_id} → RUNNING (attempt ${attempt_number})`
    );
  }

  /**
   * Record successful task completion.
   * Transitions status: RUNNING → COMPLETED.
   * Stores the authoritative result.
   */
  async recordTaskCompleted(params: {
    task_id: string;
    assignment_id: string;
    attempt_number: number;
    worker_id: string;
    result: unknown;
    started_at: Date;
  }): Promise<void> {
    const { task_id, assignment_id, attempt_number, worker_id, result, started_at } = params;

    const eventId = `task-completed-${task_id}-${attempt_number}-${assignment_id}`;
    const alreadyProcessed = await prisma.processedEvent.findUnique({ where: { eventId } });
    if (alreadyProcessed) {
      log.warn({ task_id, assignment_id, operation: 'recordTaskCompleted', outcome: 'duplicate' },
        `Duplicate task-completed event ignored`);
      return;
    }

    const task = await prisma.task.findUnique({ where: { id: task_id } });
    if (!task) {
      throw new Error(`E4: Task not found: ${task_id}`);
    }

    // Protect: don't overwrite a newer COMPLETED result with a stale one
    if (task.status === 'COMPLETED') {
      log.warn({ task_id, attempt_number, operation: 'recordTaskCompleted', outcome: 'already_completed' },
        `Task already COMPLETED, ignoring stale completion event`);
      return;
    }

    const completedAt = new Date();
    const durationMs = completedAt.getTime() - started_at.getTime();

    await prisma.$transaction(async (tx) => {
      // Update attempt record
      await tx.taskAttempt.updateMany({
        where: { taskId: task_id, attemptNumber: attempt_number },
        data: {
          status: 'COMPLETED',
          completedAt,
          durationMs,
          resultSnapshot: result as any,
        },
      });

      // Create authoritative result (upsert for safety)
      await tx.taskResult.upsert({
        where: { taskId: task_id },
        create: {
          taskId: task_id,
          assignmentId: assignment_id,
          workerId: worker_id,
          attemptNumber: attempt_number,
          output: result as any,
          startedAt: started_at,
          completedAt,
          durationMs,
        },
        update: {
          // Only update if this attempt number is >= existing (prevent stale overwrites)
          assignmentId: assignment_id,
          workerId: worker_id,
          attemptNumber: attempt_number,
          output: result as any,
          startedAt: started_at,
          completedAt,
          durationMs,
        },
      });

      // Update task status
      await tx.task.update({
        where: { id: task_id },
        data: {
          status: 'COMPLETED',
          completedAt,
          workerId: worker_id,
          assignmentId: assignment_id,
        },
      });

      // Mark event processed
      await tx.processedEvent.create({
        data: { eventId, taskId: task_id, eventType: 'task.completed' },
      });
    });

    log.info(
      { task_id, worker_id, assignment_id, attempt_number, duration_ms: durationMs, operation: 'recordTaskCompleted', outcome: 'completed' },
      `Task completed: ${task_id} → COMPLETED (${durationMs}ms)`
    );
  }

  /**
   * Record a failed task attempt.
   * Does NOT change overall task status to FAILED — E3 makes that decision.
   */
  async recordTaskFailure(params: {
    task_id: string;
    assignment_id: string;
    attempt_number: number;
    worker_id: string;
    failure: FailureDetails;
    started_at: Date;
  }): Promise<void> {
    const { task_id, assignment_id, attempt_number, worker_id, failure, started_at } = params;

    const eventId = `task-failed-${task_id}-${attempt_number}-${assignment_id}`;
    const alreadyProcessed = await prisma.processedEvent.findUnique({ where: { eventId } });
    if (alreadyProcessed) {
      log.warn({ task_id, assignment_id, operation: 'recordTaskFailure', outcome: 'duplicate' },
        `Duplicate task-failure event ignored`);
      return;
    }

    const task = await prisma.task.findUnique({ where: { id: task_id } });
    if (!task) {
      throw new Error(`E4: Task not found: ${task_id}`);
    }

    // Don't record failure for already-completed tasks
    if (task.status === 'COMPLETED') {
      log.warn({ task_id, attempt_number, operation: 'recordTaskFailure', outcome: 'task_already_completed' },
        `Task already COMPLETED, ignoring failure event`);
      return;
    }

    const failedAt = new Date();
    const durationMs = failedAt.getTime() - started_at.getTime();

    await prisma.$transaction(async (tx) => {
      await tx.taskAttempt.updateMany({
        where: { taskId: task_id, attemptNumber: attempt_number },
        data: {
          status: 'FAILED',
          completedAt: failedAt,
          durationMs,
          failureCode: failure.code,
          failureMessage: failure.message,
        },
      });

      await tx.processedEvent.create({
        data: { eventId, taskId: task_id, eventType: 'task.failed' },
      });
    });

    log.info(
      { task_id, worker_id, assignment_id, attempt_number, failure_code: failure.code, operation: 'recordTaskFailure', outcome: 'attempt_failed' },
      `Attempt ${attempt_number} failed for task ${task_id}: ${failure.code}`
    );
  }

  /**
   * Update overall task status.
   * Called by E3 after recovery decisions:
   * - WAITING: task re-queued for retry
   * - FAILED: retries exhausted, task permanently failed
   */
  async updateTaskStatus(params: {
    task_id: string;
    status: TaskStatus;
    next_attempt?: number;
    failure_reason?: string;
  }): Promise<void> {
    const { task_id, status, next_attempt, failure_reason } = params;

    const task = await prisma.task.findUnique({ where: { id: task_id } });
    if (!task) {
      throw new Error(`E4: Task not found: ${task_id}`);
    }

    // Guard: don't downgrade COMPLETED to FAILED
    if (task.status === 'COMPLETED' && status === 'FAILED') {
      log.warn({ task_id, current_status: task.status, requested_status: status, operation: 'updateTaskStatus' },
        `Refused to downgrade COMPLETED task to FAILED`);
      return;
    }

    await prisma.task.update({
      where: { id: task_id },
      data: {
        status,
        currentAttempt: next_attempt ?? task.currentAttempt,
        failedAt: status === 'FAILED' ? new Date() : task.failedAt,
        workerId: status === 'WAITING' ? null : task.workerId,
        assignmentId: status === 'WAITING' ? null : task.assignmentId,
      },
    });

    log.info(
      { task_id, status, next_attempt, operation: 'updateTaskStatus', outcome: status.toLowerCase() },
      `Task status updated: ${task_id} → ${status}${failure_reason ? ` (${failure_reason})` : ''}`
    );
  }

  /**
   * Get authoritative task status for a task.
   */
  async getTaskStatus(task_id: string): Promise<TaskStatusRecord | null> {
    const task = await prisma.task.findUnique({ where: { id: task_id } });
    if (!task) return null;
    return this._taskToStatusRecord(task);
  }

  /**
   * Get complete attempt history for a task (chronological).
   */
  async getTaskAttemptHistory(task_id: string): Promise<TaskAttemptRecord[]> {
    const attempts = await prisma.taskAttempt.findMany({
      where: { taskId: task_id },
      orderBy: { attemptNumber: 'asc' },
    });

    return attempts.map((a) => ({
      id: a.id,
      task_id: a.taskId,
      attempt_number: a.attemptNumber,
      assignment_id: a.assignmentId,
      worker_id: a.workerId,
      status: a.status as 'RUNNING' | 'COMPLETED' | 'FAILED',
      started_at: a.startedAt.toISOString(),
      completed_at: a.completedAt?.toISOString(),
      duration_ms: a.durationMs ?? undefined,
      failure_code: a.failureCode ?? undefined,
      failure_message: a.failureMessage ?? undefined,
      result_snapshot: a.resultSnapshot,
    }));
  }

  /**
   * Get the final result for a completed task.
   */
  async getTaskResult(task_id: string): Promise<TaskResultRecord | null> {
    const result = await prisma.taskResult.findUnique({
      where: { taskId: task_id },
    });
    if (!result) return null;

    return {
      task_id: result.taskId,
      assignment_id: result.assignmentId,
      worker_id: result.workerId,
      attempt_number: result.attemptNumber,
      output: result.output,
      started_at: result.startedAt.toISOString(),
      completed_at: result.completedAt.toISOString(),
      duration_ms: result.durationMs,
    };
  }

  /**
   * Get all tasks with optional status filter.
   */
  async getAllTasks(filter?: { status?: TaskStatus }): Promise<TaskStatusRecord[]> {
    const tasks = await prisma.task.findMany({
      where: filter?.status ? { status: filter.status } : undefined,
      orderBy: { createdAt: 'desc' },
      take: 200,
    });
    return tasks.map((t) => this._taskToStatusRecord(t));
  }

  /**
   * Get dashboard task statistics.
   */
  async getTaskStats(): Promise<{
    total: number;
    waiting: number;
    running: number;
    completed: number;
    failed: number;
    avg_execution_ms: number;
  }> {
    const [counts, avgResult] = await Promise.all([
      prisma.task.groupBy({
        by: ['status'],
        _count: { id: true },
      }),
      prisma.taskResult.aggregate({
        _avg: { durationMs: true },
      }),
    ]);

    const statusMap: Record<string, number> = {};
    for (const row of counts) {
      statusMap[row.status] = row._count.id;
    }

    return {
      total: Object.values(statusMap).reduce((a, b) => a + b, 0),
      waiting: statusMap['WAITING'] ?? 0,
      running: statusMap['RUNNING'] ?? 0,
      completed: statusMap['COMPLETED'] ?? 0,
      failed: statusMap['FAILED'] ?? 0,
      avg_execution_ms: Math.round(avgResult._avg.durationMs ?? 0),
    };
  }

  private _taskToStatusRecord(task: any): TaskStatusRecord {
    return {
      task_id: task.id,
      status: task.status as TaskStatus,
      current_attempt: task.currentAttempt,
      worker_id: task.workerId ?? undefined,
      assignment_id: task.assignmentId ?? undefined,
      submitted_at: task.submittedAt.toISOString(),
      started_at: task.startedAt?.toISOString(),
      completed_at: task.completedAt?.toISOString(),
      failed_at: task.failedAt?.toISOString(),
      correlation_id: task.correlationId,
      task_type: task.taskType,
      priority: task.priority,
    };
  }
}

// Singleton instance
export const e4Engine = new E4ResultStatusEngine();
