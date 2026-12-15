/**
 * Engine E1 — Job Queue & Dispatch Engine
 *
 * Manages task submission, persistent queueing, atomic claiming,
 * worker assignment, dispatch, and re-queue operations.
 *
 * E1 uses PostgreSQL SELECT FOR UPDATE SKIP LOCKED for atomic task claiming.
 * E1 never makes retry decisions — that is E3's responsibility.
 */

import { v4 as uuidv4 } from 'uuid';
import { prisma } from '../../database/prisma.js';
import { loggers } from '../../database/logger.js';
import { config } from '../../config/index.js';
import { e2Engine } from '../e2-worker-coordination/engine.js';
import { e4Engine } from '../e4-result-status/engine.js';
import type {
  TaskSubmitRequest,
  TaskSubmitResponse,
  ActiveWorkerTask,
  RequeueRequest,
  RequeueResponse,
  QueueEntry,
  AssignmentContract,
} from '../../../../../packages/shared/src/types/index.js';

const log = loggers.e1;

export class E1JobQueueEngine {
  private dispatchTimer: ReturnType<typeof setInterval> | null = null;
  private leaseCheckTimer: ReturnType<typeof setInterval> | null = null;

  /**
   * Submit a new task to the persistent queue.
   * Idempotent: same idempotency_key returns existing task.
   */
  async submitTask(request: TaskSubmitRequest): Promise<TaskSubmitResponse> {
    const idempotencyKey = request.idempotency_key ?? uuidv4();
    const correlationId = `corr-${uuidv4()}`;

    // Check idempotency
    const existing = await prisma.taskSubmissionIdempotency.findUnique({
      where: { idempotencyKey },
    });
    if (existing) {
      log.info({ task_id: existing.taskId, idempotency_key: idempotencyKey, operation: 'submitTask', outcome: 'duplicate' },
        `Duplicate submission, returning existing: ${existing.taskId}`);
      return {
        task_id: existing.taskId,
        correlation_id: correlationId,
        idempotency_key: idempotencyKey,
        status: 'ACCEPTED',
        submitted_at: new Date().toISOString(),
      };
    }

    // Validate task type
    const allowedTypes = ['ADDITION', 'TEXT_PROCESSING', 'DATA_PROCESSING', 'FAIL_ONCE', 'ALWAYS_FAIL'];
    if (!allowedTypes.includes(request.task_type)) {
      throw new Error(`Invalid task type: ${request.task_type}. Allowed: ${allowedTypes.join(', ')}`);
    }

    const taskId = `task-${uuidv4()}`;
    const availableAt = new Date(Date.now() + (request.delay_ms ?? 0));

    await prisma.$transaction(async (tx) => {
      // Create idempotency record
      await tx.taskSubmissionIdempotency.create({
        data: { idempotencyKey, taskId },
      });

      // Create queue entry
      await tx.queueJob.create({
        data: {
          taskId,
          taskType: request.task_type,
          payload: request.payload as any,
          priority: request.priority ?? 5,
          attemptNumber: 1,
          idempotencyKey,
          correlationId,
          status: 'WAITING',
          availableAt,
        },
      });
    });

    // Notify E4 to create initial status record
    await e4Engine.registerTask({
      task_id: taskId,
      task_type: request.task_type,
      payload: request.payload,
      priority: request.priority ?? 5,
      correlation_id: correlationId,
      idempotency_key: idempotencyKey,
    });

    log.info(
      { task_id: taskId, task_type: request.task_type, priority: request.priority, operation: 'submitTask', outcome: 'queued' },
      `Task submitted: ${taskId} [${request.task_type}] priority=${request.priority ?? 5}`
    );

    return {
      task_id: taskId,
      correlation_id: correlationId,
      idempotency_key: idempotencyKey,
      status: 'ACCEPTED',
      submitted_at: new Date().toISOString(),
    };
  }

  /**
   * Dispatch loop — atomically claim tasks and assign to available workers.
   * Uses SELECT FOR UPDATE SKIP LOCKED to prevent double-dispatch.
   */
  async dispatchNext(): Promise<boolean> {
    // 1. Get available workers
    const workers = await e2Engine.getAvailableWorkers();
    if (workers.length === 0) return false;

    // 2. Try each worker until we successfully dispatch
    for (const worker of workers) {
      const dispatched = await this.dispatchToWorker(worker.worker_id);
      if (dispatched) return true;
    }

    return false;
  }

  /**
   * Atomically claim one task and assign it to a specific worker.
   */
  async dispatchToWorker(workerId: string): Promise<boolean> {
    return this._tryDispatchToWorker(workerId);
  }

  /**
   * Atomically claim one task and assign it to a specific worker.
   */
  private async _tryDispatchToWorker(workerId: string): Promise<boolean> {
    const assignmentId = `asgn-${uuidv4()}`;

    // 1. E1 reserves worker slot in E2 first
    const acquired = await e2Engine.tryAcquireWorker(workerId, assignmentId);
    if (!acquired) {
      return false;
    }

    try {
      const leaseExpiresAt = new Date(Date.now() + config.dispatch.leaseTimeoutMs);

      // 2. Atomically claim one waiting job using SELECT FOR UPDATE SKIP LOCKED
      const result = await prisma.$transaction(async (tx) => {
        const claimed = await tx.$queryRaw<any[]>`
          SELECT id, "task_id", "task_type", payload, priority, "attempt_number", 
                 "idempotency_key", "correlation_id", "available_at"
          FROM queue_jobs
          WHERE status = 'WAITING' 
            AND available_at <= NOW()
          ORDER BY priority ASC, available_at ASC
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        `;

        if (!claimed || claimed.length === 0) {
          return null;
        }

        const job = claimed[0];

        // 3. Create assignment record
        await tx.taskAssignment.create({
          data: {
            id: assignmentId,
            taskId: job.task_id,
            workerId,
            queueJobId: job.id,
            attemptNumber: job.attempt_number,
            correlationId: job.correlation_id,
            status: 'DISPATCHED',
            leaseExpiresAt,
          },
        });

        // 4. Create worker delivery record
        await tx.workerDelivery.create({
          data: {
            assignmentId,
            workerId,
            taskId: job.task_id,
            status: 'PENDING',
          },
        });

        // 5. Update queue job to DISPATCHED
        await tx.queueJob.update({
          where: { id: job.id },
          data: {
            status: 'DISPATCHED',
            claimedAt: new Date(),
            claimedBy: workerId,
          },
        });

        return job;
      });

      if (!result) {
        // No task available to claim — release worker reservation
        await e2Engine.releaseWorker(workerId, assignmentId);
        return false;
      }

      log.info(
        {
          task_id: result.task_id,
          worker_id: workerId,
          assignment_id: assignmentId,
          attempt_number: result.attempt_number,
          operation: 'dispatch',
          outcome: 'dispatched',
        },
        `Task dispatched: ${result.task_id} → ${workerId} (assignment: ${assignmentId})`
      );

      return true;
    } catch (err) {
      // If error occurred during claim, release reservation
      await e2Engine.releaseWorker(workerId, assignmentId);
      log.error({ worker_id: workerId, error: err, operation: 'tryDispatchToWorker', outcome: 'error' },
        `Dispatch error for worker ${workerId}: ${err}`);
      return false;
    }
  }

  /**
   * Worker polls this to get its pending assignments.
   * Returns unfinished assignments for the given worker.
   */
  async getActiveTasksForWorker(workerId: string): Promise<ActiveWorkerTask[]> {
    const assignments = await prisma.taskAssignment.findMany({
      where: {
        workerId,
        status: { in: ['ASSIGNED', 'DISPATCHED', 'ACKNOWLEDGED', 'RUNNING'] },
      },
      orderBy: { assignedAt: 'asc' },
    });

    return assignments.map((a) => ({
      task_id: a.taskId,
      worker_id: a.workerId,
      assignment_id: a.id,
      attempt_number: a.attemptNumber,
      assignment_status: a.status as any,
      assigned_at: a.assignedAt.toISOString(),
      correlation_id: a.correlationId,
      lease_expires_at: a.leaseExpiresAt.toISOString(),
    }));
  }

  /**
   * Worker polls this to get task details for a specific assignment.
   */
  async getAssignmentWithTask(assignmentId: string): Promise<{
    assignment: AssignmentContract;
    task: { task_id: string; task_type: string; payload: unknown; attempt_number: number };
  } | null> {
    const assignment = await prisma.taskAssignment.findUnique({
      where: { id: assignmentId },
      include: { queueJob: true },
    });

    if (!assignment) return null;

    return {
      assignment: {
        assignment_id: assignment.id,
        task_id: assignment.taskId,
        worker_id: assignment.workerId,
        attempt_number: assignment.attemptNumber,
        assigned_at: assignment.assignedAt.toISOString(),
        assignment_status: assignment.status as any,
        correlation_id: assignment.correlationId,
        lease_expires_at: assignment.leaseExpiresAt.toISOString(),
      },
      task: {
        task_id: assignment.taskId,
        task_type: assignment.queueJob.taskType,
        payload: assignment.queueJob.payload,
        attempt_number: assignment.attemptNumber,
      },
    };
  }

  /**
   * Worker acknowledges receipt of an assignment.
   * Prevents the broker from considering the delivery lost.
   */
  async acknowledgeAssignment(assignmentId: string, workerId: string): Promise<{ success: boolean }> {
    const assignment = await prisma.taskAssignment.findUnique({ where: { id: assignmentId } });

    if (!assignment || assignment.workerId !== workerId) {
      return { success: false };
    }

    if (assignment.acknowledgedAt !== null) {
      log.warn({ assignment_id: assignmentId, operation: 'acknowledgeAssignment', outcome: 'duplicate' },
        `Duplicate acknowledgement ignored: ${assignmentId}`);
      return { success: true }; // Idempotent
    }

    await prisma.$transaction(async (tx) => {
      await tx.taskAssignment.update({
        where: { id: assignmentId },
        data: { status: 'ACKNOWLEDGED', acknowledgedAt: new Date() },
      });

      await tx.workerDelivery.updateMany({
        where: { assignmentId, status: 'PENDING' },
        data: { status: 'ACKNOWLEDGED', acknowledgedAt: new Date() },
      });
    });

    log.info({ assignment_id: assignmentId, worker_id: workerId, operation: 'acknowledgeAssignment', outcome: 'acknowledged' },
      `Assignment acknowledged: ${assignmentId}`);

    return { success: true };
  }

  /**
   * Renew an assignment lease (for long-running tasks).
   */
  async renewLease(assignmentId: string, workerId: string): Promise<{ success: boolean; new_expires_at?: string }> {
    const assignment = await prisma.taskAssignment.findUnique({ where: { id: assignmentId } });

    if (!assignment || assignment.workerId !== workerId) {
      return { success: false };
    }

    if (!['ACKNOWLEDGED', 'RUNNING'].includes(assignment.status)) {
      return { success: false };
    }

    const newExpiresAt = new Date(Date.now() + config.dispatch.leaseTimeoutMs);

    await prisma.taskAssignment.update({
      where: { id: assignmentId },
      data: { leaseExpiresAt: newExpiresAt, leaseRenewedAt: new Date() },
    });

    return { success: true, new_expires_at: newExpiresAt.toISOString() };
  }

  /**
   * Complete an assignment (called by worker after E4 records result).
   */
  async completeAssignment(assignmentId: string, workerId: string): Promise<void> {
    const assignment = await prisma.taskAssignment.findUnique({ where: { id: assignmentId } });
    if (!assignment || assignment.workerId !== workerId) return;

    await prisma.$transaction(async (tx) => {
      await tx.taskAssignment.update({
        where: { id: assignmentId },
        data: { status: 'COMPLETED', completedAt: new Date() },
      });

      await tx.queueJob.update({
        where: { id: assignment.queueJobId },
        data: { status: 'COMPLETED' },
      });

      await tx.workerDelivery.updateMany({
        where: { assignmentId },
        data: { status: 'COMPLETED', completedAt: new Date() },
      });
    });

    // Release worker capacity
    await e2Engine.releaseWorker(workerId, assignmentId);

    log.info({ assignment_id: assignmentId, worker_id: workerId, task_id: assignment.taskId, operation: 'completeAssignment', outcome: 'completed' },
      `Assignment completed: ${assignmentId}`);
  }

  /**
   * Fail an assignment (called by worker on error).
   */
  async failAssignment(assignmentId: string, workerId: string): Promise<void> {
    const assignment = await prisma.taskAssignment.findUnique({ where: { id: assignmentId } });
    if (!assignment || assignment.workerId !== workerId) return;

    await prisma.$transaction(async (tx) => {
      await tx.taskAssignment.update({
        where: { id: assignmentId },
        data: { status: 'FAILED', completedAt: new Date() },
      });

      await tx.queueJob.update({
        where: { id: assignment.queueJobId },
        data: { status: 'FAILED' },
      });

      await tx.workerDelivery.updateMany({
        where: { assignmentId },
        data: { status: 'FAILED' },
      });
    });

    // Release worker capacity
    await e2Engine.releaseWorker(workerId, assignmentId);

    log.info({ assignment_id: assignmentId, worker_id: workerId, task_id: assignment.taskId, operation: 'failAssignment', outcome: 'failed' },
      `Assignment failed: ${assignmentId}`);
  }

  /**
   * Re-queue a task. Called by E3 during recovery.
   * E1 does NOT validate retry limits — that is E3's responsibility.
   */
  async requeueTask(request: RequeueRequest): Promise<RequeueResponse> {
    // Idempotent check
    const existing = await prisma.requeueRequest.findUnique({
      where: { idempotencyKey: request.idempotency_key },
    });

    if (existing) {
      log.info({ task_id: request.task_id, idempotency_key: request.idempotency_key, operation: 'requeueTask', outcome: 'duplicate' },
        `Duplicate re-queue request, returning existing: ${existing.id}`);
      return {
        accepted: existing.status === 'ACCEPTED',
        idempotency_key: request.idempotency_key,
        duplicate: true,
        queue_job_id: existing.id,
      };
    }

    // Validate task exists
    const task = await e4Engine.getTaskStatus(request.task_id);
    if (!task) {
      await prisma.requeueRequest.create({
        data: {
          taskId: request.task_id,
          attemptNumber: request.attempt_number,
          idempotencyKey: request.idempotency_key,
          availableAt: new Date(request.available_at),
          correlationId: request.correlation_id,
          reason: request.reason,
          status: 'REJECTED',
          processedAt: new Date(),
        },
      });
      return { accepted: false, idempotency_key: request.idempotency_key, duplicate: false };
    }

    // Create new queue job for the next attempt
    const queueJobId = await prisma.$transaction(async (tx) => {
      const requeueRecord = await tx.requeueRequest.create({
        data: {
          taskId: request.task_id,
          attemptNumber: request.attempt_number,
          idempotencyKey: request.idempotency_key,
          availableAt: new Date(request.available_at),
          correlationId: request.correlation_id,
          reason: request.reason,
          status: 'PENDING',
        },
      });

      // Create new queue entry for the next attempt
      const queueJob = await tx.queueJob.create({
        data: {
          taskId: request.task_id,
          taskType: task.task_type,
          payload: task.task_type as any, // Will be loaded from task
          priority: task.priority,
          attemptNumber: request.attempt_number,
          idempotencyKey: `requeue-${request.idempotency_key}`,
          correlationId: request.correlation_id,
          status: 'WAITING',
          availableAt: new Date(request.available_at),
        },
      });

      await tx.requeueRequest.update({
        where: { id: requeueRecord.id },
        data: { status: 'ACCEPTED', processedAt: new Date() },
      });

      return queueJob.id;
    });

    log.info(
      {
        task_id: request.task_id,
        attempt_number: request.attempt_number,
        available_at: request.available_at,
        operation: 'requeueTask',
        outcome: 'accepted',
      },
      `Task re-queued: ${request.task_id} attempt ${request.attempt_number} (available at ${request.available_at})`
    );

    return {
      accepted: true,
      idempotency_key: request.idempotency_key,
      queue_job_id: queueJobId,
      duplicate: false,
    };
  }

  /**
   * Get current queue entries for dashboard.
   */
  async getQueue(limit = 100): Promise<QueueEntry[]> {
    const jobs = await prisma.queueJob.findMany({
      where: { status: { in: ['WAITING', 'CLAIMED', 'DISPATCHED'] } },
      orderBy: [{ priority: 'asc' }, { availableAt: 'asc' }],
      take: limit,
    });

    return jobs.map((j) => ({
      job_id: j.id,
      task_id: j.taskId,
      task_type: j.taskType,
      priority: j.priority,
      attempt_number: j.attemptNumber,
      status: j.status,
      available_at: j.availableAt.toISOString(),
      created_at: j.createdAt.toISOString(),
      claimed_by: j.claimedBy ?? undefined,
    }));
  }

  /**
   * Get queue statistics.
   */
  async getQueueStats(): Promise<{
    queue_depth: number;
    waiting: number;
    claimed: number;
    dispatched: number;
    delayed: number;
  }> {
    const now = new Date();

    const [counts, delayed] = await Promise.all([
      prisma.queueJob.groupBy({
        by: ['status'],
        where: { status: { in: ['WAITING', 'CLAIMED', 'DISPATCHED'] } },
        _count: { id: true },
      }),
      prisma.queueJob.count({
        where: { status: 'WAITING', availableAt: { gt: now } },
      }),
    ]);

    const statusMap: Record<string, number> = {};
    for (const row of counts) {
      statusMap[row.status] = row._count.id;
    }

    const waiting = statusMap['WAITING'] ?? 0;
    const claimed = statusMap['CLAIMED'] ?? 0;
    const dispatched = statusMap['DISPATCHED'] ?? 0;

    return {
      queue_depth: waiting + claimed,
      waiting,
      claimed,
      dispatched,
      delayed,
    };
  }

  /**
   * Check and handle expired leases.
   * Reports orphaned tasks to E3 via outbox.
   */
  async checkExpiredLeases(): Promise<void> {
    const now = new Date();

    const expiredAssignments = await prisma.taskAssignment.findMany({
      where: {
        status: { in: ['DISPATCHED', 'ACKNOWLEDGED', 'RUNNING'] },
        leaseExpiresAt: { lt: now },
      },
    });

    for (const assignment of expiredAssignments) {
      log.warn(
        { task_id: assignment.taskId, worker_id: assignment.workerId, assignment_id: assignment.id, operation: 'checkExpiredLeases', outcome: 'expired' },
        `Lease expired for assignment: ${assignment.id}`
      );

      // Mark assignment as expired
      await prisma.taskAssignment.update({
        where: { id: assignment.id },
        data: { status: 'EXPIRED' },
      });

      await prisma.queueJob.update({
        where: { id: assignment.queueJobId },
        data: { status: 'FAILED' },
      });

      await prisma.workerDelivery.updateMany({
        where: { assignmentId: assignment.id, status: { notIn: ['COMPLETED', 'FAILED'] } },
        data: { status: 'EXPIRED' },
      });

      // Create outbox event for E3
      await prisma.outboxEvent.create({
        data: {
          eventType: 'task.attempt_failed',
          aggregateId: assignment.taskId,
          aggregateType: 'task',
          payload: {
            event_id: `evt-lease-expired-${assignment.id}-${Date.now()}`,
            event_type: 'task.attempt_failed',
            task_id: assignment.taskId,
            worker_id: assignment.workerId,
            assignment_id: assignment.id,
            attempt_number: assignment.attemptNumber,
            failure: {
              code: 'LEASE_EXPIRED',
              message: `Assignment lease expired without completion`,
              retryable: true,
            },
            occurred_at: now.toISOString(),
            correlation_id: assignment.correlationId,
          },
          status: 'PENDING',
        },
      });

      // Release worker slot
      await e2Engine.releaseWorker(assignment.workerId, assignment.id);
    }
  }

  /**
   * Start the dispatch loop.
   */
  startDispatcher(): void {
    if (this.dispatchTimer) return;

    this.dispatchTimer = setInterval(() => {
      this.dispatchNext().catch((err) => {
        log.error({ error: err, operation: 'dispatchLoop' }, `Dispatch loop error: ${err}`);
      });
    }, config.dispatch.intervalMs);

    this.leaseCheckTimer = setInterval(() => {
      this.checkExpiredLeases().catch((err) => {
        log.error({ error: err, operation: 'leaseCheck' }, `Lease check error: ${err}`);
      });
    }, config.dispatch.leaseTimeoutMs / 3);

    log.info({ operation: 'startDispatcher' },
      `E1 dispatcher started (interval=${config.dispatch.intervalMs}ms)`);
  }

  /**
   * Stop the dispatch loop.
   */
  stopDispatcher(): void {
    if (this.dispatchTimer) {
      clearInterval(this.dispatchTimer);
      this.dispatchTimer = null;
    }
    if (this.leaseCheckTimer) {
      clearInterval(this.leaseCheckTimer);
      this.leaseCheckTimer = null;
    }
    log.info({ operation: 'stopDispatcher' }, 'E1 dispatcher stopped');
  }

  /**
   * Get task assignments for a specific task.
   */
  async getTaskAssignments(taskId: string): Promise<AssignmentContract[]> {
    const assignments = await prisma.taskAssignment.findMany({
      where: { taskId },
      orderBy: { attemptNumber: 'asc' },
    });

    return assignments.map((a) => ({
      assignment_id: a.id,
      task_id: a.taskId,
      worker_id: a.workerId,
      attempt_number: a.attemptNumber,
      assigned_at: a.assignedAt.toISOString(),
      assignment_status: a.status as any,
      correlation_id: a.correlationId,
      lease_expires_at: a.leaseExpiresAt.toISOString(),
    }));
  }
}

// Singleton instance
export const e1Engine = new E1JobQueueEngine();
