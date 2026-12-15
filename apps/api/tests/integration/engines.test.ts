/**
 * Integration Tests — Full E1 → E2 → E4 → E3 flow
 * Requires a running PostgreSQL database (via docker-compose).
 */

import { describe, it, expect, beforeAll, afterAll, afterEach } from 'vitest';
import { prisma } from '../../src/database/prisma.js';
import { e1Engine } from '../../src/engines/e1-job-queue/engine.js';
import { e2Engine } from '../../src/engines/e2-worker-coordination/engine.js';
import { e3Engine } from '../../src/engines/e3-failure-recovery/engine.js';
import { e4Engine } from '../../src/engines/e4-result-status/engine.js';
import { v4 as uuidv4 } from 'uuid';

// ============================================================
// Test helpers
// ============================================================

function uniqueWorkerId() {
  return `test-worker-${uuidv4().slice(0, 8)}`;
}

function uniqueTaskId() {
  return `test-task-${uuidv4().slice(0, 8)}`;
}

async function cleanupTask(taskId: string) {
  await prisma.workerDelivery.deleteMany({ where: { taskId } });
  await prisma.taskAssignment.deleteMany({ where: { taskId } });
  await prisma.processedEvent.deleteMany({ where: { taskId } });
  await prisma.taskResult.deleteMany({ where: { taskId } });
  await prisma.taskAttempt.deleteMany({ where: { taskId } });
  await prisma.queueJob.deleteMany({ where: { taskId } });
  await prisma.requeueRequest.deleteMany({ where: { taskId } });
  await prisma.taskSubmissionIdempotency.deleteMany({ where: { taskId } });
  await prisma.recoveryHistory.deleteMany({ where: { taskId } });
  await prisma.recoveryRecord.deleteMany({ where: { taskId } });
  await prisma.recoveryEventInbox.deleteMany({ where: { taskId } });
  await prisma.task.deleteMany({ where: { id: taskId } });
}

async function cleanupTestData(workerId: string) {
  try {
    // 1. Mark worker DISCONNECTED so running background dispatchers ignore it
    await prisma.worker.updateMany({
      where: { id: workerId },
      data: { status: 'DISCONNECTED' },
    });
    // 2. Clean up worker dependent records
    await prisma.workerDelivery.deleteMany({
      where: { workerId },
    });
    await prisma.workerReservation.deleteMany({
      where: { workerId },
    });
    await prisma.workerEvent.deleteMany({
      where: { workerId },
    });
    await prisma.taskAssignment.deleteMany({
      where: { workerId },
    });
    // 3. Delete worker
    await prisma.worker.deleteMany({
      where: { id: workerId },
    });
  } catch (err) {
    // ignore cleanup errors
  }
}

// ============================================================
// E4 Tests
// ============================================================

describe('E4 — Result & Status Engine', () => {
  it('registers a task with WAITING status', async () => {
    const taskId = `task-${uuidv4()}`;
    const record = await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: { values: [1, 2, 3] },
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    expect(record.task_id).toBe(taskId);
    expect(record.status).toBe('WAITING');
    expect(record.current_attempt).toBe(1);

    // Cleanup
    await prisma.task.delete({ where: { id: taskId } });
  });

  it('is idempotent: registering same task twice returns existing', async () => {
    const taskId = `task-${uuidv4()}`;
    const idemKey = `idem-${uuidv4()}`;

    const first = await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: idemKey,
    });

    const second = await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: idemKey,
    });

    expect(first.task_id).toBe(second.task_id);

    await prisma.task.delete({ where: { id: taskId } });
  });

  it('records task started → RUNNING status', async () => {
    const taskId = `task-${uuidv4()}`;
    const assignmentId = `asgn-${uuidv4()}`;
    const workerId = `wrk-${uuidv4()}`;

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    await e4Engine.recordTaskStarted({
      task_id: taskId,
      worker_id: workerId,
      assignment_id: assignmentId,
      attempt_number: 1,
    });

    const status = await e4Engine.getTaskStatus(taskId);
    expect(status?.status).toBe('RUNNING');
    expect(status?.worker_id).toBe(workerId);

    // Cleanup
    await prisma.processedEvent.deleteMany({ where: { taskId } });
    await prisma.taskAttempt.deleteMany({ where: { taskId } });
    await prisma.task.delete({ where: { id: taskId } });
  });

  it('records task completed → COMPLETED status with result', async () => {
    const taskId = `task-${uuidv4()}`;
    const assignmentId = `asgn-${uuidv4()}`;
    const workerId = `wrk-${uuidv4()}`;
    const startedAt = new Date();

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    await e4Engine.recordTaskStarted({
      task_id: taskId,
      worker_id: workerId,
      assignment_id: assignmentId,
      attempt_number: 1,
    });

    await e4Engine.recordTaskCompleted({
      task_id: taskId,
      assignment_id: assignmentId,
      attempt_number: 1,
      worker_id: workerId,
      result: { sum: 60, values: [10, 20, 30] },
      started_at: startedAt,
    });

    const status = await e4Engine.getTaskStatus(taskId);
    expect(status?.status).toBe('COMPLETED');

    const result = await e4Engine.getTaskResult(taskId);
    expect(result).not.toBeNull();
    expect((result?.output as any)?.sum).toBe(60);

    // Cleanup
    await prisma.processedEvent.deleteMany({ where: { taskId } });
    await prisma.taskResult.deleteMany({ where: { taskId } });
    await prisma.taskAttempt.deleteMany({ where: { taskId } });
    await prisma.task.delete({ where: { id: taskId } });
  });

  it('prevents stale failure overwriting COMPLETED status', async () => {
    const taskId = `task-${uuidv4()}`;
    const assignmentId = `asgn-${uuidv4()}`;
    const workerId = `wrk-${uuidv4()}`;
    const startedAt = new Date();

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    // Complete the task
    await e4Engine.recordTaskStarted({ task_id: taskId, worker_id: workerId, assignment_id: assignmentId, attempt_number: 1 });
    await e4Engine.recordTaskCompleted({ task_id: taskId, assignment_id: assignmentId, attempt_number: 1, worker_id: workerId, result: { ok: true }, started_at: startedAt });

    // Try to record a failure (stale event) — should be ignored
    await e4Engine.recordTaskFailure({
      task_id: taskId,
      assignment_id: assignmentId,
      attempt_number: 1,
      worker_id: workerId,
      failure: { code: 'STALE_FAILURE', message: 'Should not overwrite', retryable: false },
      started_at: startedAt,
    });

    // Task must still be COMPLETED
    const status = await e4Engine.getTaskStatus(taskId);
    expect(status?.status).toBe('COMPLETED');

    // Cleanup
    await prisma.processedEvent.deleteMany({ where: { taskId } });
    await prisma.taskResult.deleteMany({ where: { taskId } });
    await prisma.taskAttempt.deleteMany({ where: { taskId } });
    await prisma.task.delete({ where: { id: taskId } });
  });

  it('records complete attempt history in chronological order', async () => {
    const taskId = `task-${uuidv4()}`;
    const workerId = `wrk-${uuidv4()}`;

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'FAIL_ONCE',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    // Attempt 1: fail
    const asgn1 = `asgn-${uuidv4()}`;
    await e4Engine.recordTaskStarted({ task_id: taskId, worker_id: workerId, assignment_id: asgn1, attempt_number: 1 });
    await e4Engine.recordTaskFailure({
      task_id: taskId, assignment_id: asgn1, attempt_number: 1, worker_id: workerId,
      failure: { code: 'EXECUTION_TIMEOUT', message: 'timed out', retryable: true },
      started_at: new Date(),
    });

    // Update to WAITING (simulating E3 requeue)
    await e4Engine.updateTaskStatus({ task_id: taskId, status: 'WAITING', next_attempt: 2 });

    // Attempt 2: succeed
    const asgn2 = `asgn-${uuidv4()}`;
    await e4Engine.recordTaskStarted({ task_id: taskId, worker_id: workerId, assignment_id: asgn2, attempt_number: 2 });
    await e4Engine.recordTaskCompleted({ task_id: taskId, assignment_id: asgn2, attempt_number: 2, worker_id: workerId, result: { ok: true }, started_at: new Date() });

    const attempts = await e4Engine.getTaskAttemptHistory(taskId);
    expect(attempts).toHaveLength(2);
    expect(attempts[0].attempt_number).toBe(1);
    expect(attempts[0].status).toBe('FAILED');
    expect(attempts[1].attempt_number).toBe(2);
    expect(attempts[1].status).toBe('COMPLETED');

    // Cleanup
    await prisma.processedEvent.deleteMany({ where: { taskId } });
    await prisma.taskResult.deleteMany({ where: { taskId } });
    await prisma.taskAttempt.deleteMany({ where: { taskId } });
    await prisma.task.delete({ where: { id: taskId } });
  });
});

// ============================================================
// E2 Tests
// ============================================================

describe('E2 — Worker Coordination Engine', () => {
  it('registers a worker with AVAILABLE status', async () => {
    const workerId = uniqueWorkerId();
    const worker = await e2Engine.registerWorker({
      worker_id: workerId,
      worker_name: `Test Worker ${workerId}`,
      concurrency_limit: 2,
    });

    expect(worker.worker_id).toBe(workerId);
    expect(worker.worker_status).toBe('AVAILABLE');
    expect(worker.concurrency_limit).toBe(2);

    await cleanupTestData(workerId);
  });

  it('is idempotent: re-registering an existing worker succeeds', async () => {
    const workerId = uniqueWorkerId();
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test', concurrency_limit: 2 });
    const second = await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test Updated', concurrency_limit: 3 });
    expect(second.worker_status).toBe('AVAILABLE');

    await cleanupTestData(workerId);
  });

  it('receives a heartbeat and updates timestamp', async () => {
    const workerId = uniqueWorkerId();
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test', concurrency_limit: 2 });

    const before = new Date();
    await new Promise((r) => setTimeout(r, 50));
    const result = await e2Engine.receiveHeartbeat(workerId);
    expect(result.accepted).toBe(true);

    const worker = await e2Engine.getWorkerStatus(workerId);
    expect(new Date(worker!.last_heartbeat_at).getTime()).toBeGreaterThanOrEqual(before.getTime());

    await cleanupTestData(workerId);
  });

  it('returns false for heartbeat from unknown worker', async () => {
    const result = await e2Engine.receiveHeartbeat('nonexistent-worker-xyz');
    expect(result.accepted).toBe(false);
  });

  it('tryAcquireWorker succeeds when worker has capacity', async () => {
    const workerId = uniqueWorkerId();
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test', concurrency_limit: 2 });

    const assignmentId = `asgn-${uuidv4()}`;
    const result = await e2Engine.tryAcquireWorker(workerId, assignmentId);
    expect(result).toBe(true);

    // Verify worker assignment count increased
    const worker = await e2Engine.getWorkerStatus(workerId);
    expect(worker!.current_active_assignments).toBe(1);

    await cleanupTestData(workerId);
  });

  it('tryAcquireWorker fails when at concurrency limit', async () => {
    const workerId = uniqueWorkerId();
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test', concurrency_limit: 1 });

    const asgn1 = `asgn-${uuidv4()}`;
    await e2Engine.tryAcquireWorker(workerId, asgn1);

    const asgn2 = `asgn-${uuidv4()}`;
    const result = await e2Engine.tryAcquireWorker(workerId, asgn2);
    expect(result).toBe(false);

    await cleanupTestData(workerId);
  });

  it('releases worker slot correctly', async () => {
    const workerId = uniqueWorkerId();
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Test', concurrency_limit: 2 });

    const assignmentId = `asgn-${uuidv4()}`;
    await e2Engine.tryAcquireWorker(workerId, assignmentId);
    await e2Engine.releaseWorker(workerId, assignmentId);

    const worker = await e2Engine.getWorkerStatus(workerId);
    expect(worker!.current_active_assignments).toBe(0);
    expect(worker!.worker_status).toBe('AVAILABLE');

    await cleanupTestData(workerId);
  });
});

// ============================================================
// E1 Tests
// ============================================================

describe('E1 — Job Queue Engine', () => {
  it('submits a task and creates queue entry', async () => {
    const idemKey = `idem-${uuidv4()}`;
    const result = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { operation: 'sum', values: [1, 2, 3] },
      priority: 5,
      idempotency_key: idemKey,
    });

    expect(result.status).toBe('ACCEPTED');
    expect(result.task_id).toBeTruthy();
    expect(result.idempotency_key).toBe(idemKey);

    // Verify queue entry exists
    const queue = await e1Engine.getQueue();
    const entry = queue.find((e) => e.task_id === result.task_id);
    expect(entry).toBeDefined();
    expect(entry?.status).toBe('WAITING');

    // Cleanup
    await cleanupTask(result.task_id);
  });

  it('is idempotent: duplicate submission returns same task ID', async () => {
    const idemKey = `idem-${uuidv4()}`;
    const first = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { values: [1, 2] },
      idempotency_key: idemKey,
    });

    const second = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { values: [1, 2] },
      idempotency_key: idemKey,
    });

    expect(first.task_id).toBe(second.task_id);

    // Cleanup
    await cleanupTask(first.task_id);
  });

  it('rejects invalid task type', async () => {
    await expect(
      e1Engine.submitTask({
        task_type: 'INVALID_TYPE' as any,
        payload: {},
      })
    ).rejects.toThrow();
  });

  it('respects delayed task availability', async () => {
    const idemKey = `idem-${uuidv4()}`;
    const result = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { values: [1] },
      idempotency_key: idemKey,
      delay_ms: 60000, // 60 seconds in future
    });

    const queue = await e1Engine.getQueue();
    const entry = queue.find((e) => e.task_id === result.task_id);

    if (entry) {
      const availableAt = new Date(entry.available_at);
      expect(availableAt.getTime()).toBeGreaterThan(Date.now() + 50000);
    }

    // Cleanup
    await cleanupTask(result.task_id);
  });

  it('requeueTask creates new queue entry for next attempt', async () => {
    // First submit a task
    const idemKey = `idem-${uuidv4()}`;
    const submitted = await e1Engine.submitTask({
      task_type: 'FAIL_ONCE',
      payload: { fail_on_attempt: 1 },
      idempotency_key: idemKey,
    });

    const requeueIdemKey = `requeue-${uuidv4()}`;
    const requeueResult = await e1Engine.requeueTask({
      task_id: submitted.task_id,
      attempt_number: 2,
      available_at: new Date(Date.now() + 1000).toISOString(),
      idempotency_key: requeueIdemKey,
      reason: 'Test retry',
      correlation_id: `corr-${uuidv4()}`,
    });

    expect(requeueResult.accepted).toBe(true);
    expect(requeueResult.duplicate).toBe(false);

    // Cleanup
    await cleanupTask(submitted.task_id);
  });

  it('requeueTask is idempotent with same idempotency key', async () => {
    const idemKey = `idem-${uuidv4()}`;
    const submitted = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { values: [1] },
      idempotency_key: idemKey,
    });

    const requeueIdemKey = `requeue-${uuidv4()}`;
    const availableAt = new Date(Date.now() + 1000).toISOString();
    const corr = `corr-${uuidv4()}`;

    const first = await e1Engine.requeueTask({ task_id: submitted.task_id, attempt_number: 2, available_at: availableAt, idempotency_key: requeueIdemKey, correlation_id: corr });
    const second = await e1Engine.requeueTask({ task_id: submitted.task_id, attempt_number: 2, available_at: availableAt, idempotency_key: requeueIdemKey, correlation_id: corr });

    expect(first.accepted).toBe(true);
    expect(second.duplicate).toBe(true);

    // Cleanup
    await cleanupTask(submitted.task_id);
  });
});

// ============================================================
// E3 Tests (Integration)
// ============================================================

describe('E3 — Failure Recovery Engine (Integration)', () => {
  it('handles duplicate events idempotently', async () => {
    const taskId = `task-${uuidv4()}`;
    const assignmentId = `asgn-${uuidv4()}`;
    const eventId = `evt-dup-${uuidv4()}`;

    // Register task
    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ALWAYS_FAIL',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    const event = {
      event_id: eventId,
      event_type: 'task.attempt_failed' as const,
      task_id: taskId,
      worker_id: 'wrk-test',
      assignment_id: assignmentId,
      attempt_number: 1,
      failure: { code: 'EXECUTION_TIMEOUT', message: 'timed out', retryable: true },
      occurred_at: new Date().toISOString(),
      correlation_id: `corr-${uuidv4()}`,
    };

    const first = await e3Engine.handleTaskFailure(event);
    const second = await e3Engine.handleTaskFailure(event); // Same event_id

    expect(second.outcome).toBe('DUPLICATE_EVENT');

    // Cleanup
    await cleanupTask(taskId);
  });

  it('skips recovery for already-completed tasks', async () => {
    const taskId = `task-${uuidv4()}`;
    const assignmentId = `asgn-${uuidv4()}`;
    const workerId = `wrk-${uuidv4()}`;

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    // Mark task as completed
    await e4Engine.recordTaskStarted({ task_id: taskId, worker_id: workerId, assignment_id: assignmentId, attempt_number: 1 });
    await e4Engine.recordTaskCompleted({ task_id: taskId, assignment_id: assignmentId, attempt_number: 1, worker_id: workerId, result: { ok: true }, started_at: new Date() });

    // Try to recover a completed task
    const result = await e3Engine.handleTaskFailure({
      event_id: `evt-${uuidv4()}`,
      event_type: 'task.attempt_failed',
      task_id: taskId,
      worker_id: workerId,
      assignment_id: assignmentId,
      attempt_number: 1,
      failure: { code: 'STALE_FAILURE', message: 'stale', retryable: true },
      occurred_at: new Date().toISOString(),
      correlation_id: `corr-${uuidv4()}`,
    });

    expect(result.outcome).toBe('ALREADY_COMPLETED');

    // Cleanup
    await cleanupTask(taskId);
  });

  it('marks task as TERMINAL_FAILURE after exhausting retries', async () => {
    const taskId = `task-${uuidv4()}`;

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ALWAYS_FAIL',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    // Process 3 failures (max_attempts = 3)
    for (let attempt = 1; attempt <= 3; attempt++) {
      const result = await e3Engine.handleTaskFailure({
        event_id: `evt-exhausted-${uuidv4()}`,
        event_type: 'task.attempt_failed',
        task_id: taskId,
        worker_id: 'wrk-test',
        assignment_id: `asgn-${uuidv4()}`,
        attempt_number: attempt,
        failure: { code: 'SIMULATED_ERROR', message: 'always fails', retryable: true },
        occurred_at: new Date().toISOString(),
        correlation_id: `corr-${uuidv4()}`,
      });

      if (attempt < 3) {
        expect(['REQUEUED', 'DUPLICATE_EVENT']).toContain(result.outcome);
      } else {
        // 3rd attempt should be terminal
        expect(result.outcome).toBe('TERMINAL_FAILURE');
      }
    }

    const finalStatus = await e4Engine.getTaskStatus(taskId);
    expect(finalStatus?.status).toBe('FAILED');

    // Cleanup
    await cleanupTask(taskId);
  });

  it('does not retry NON_RETRYABLE failures', async () => {
    const taskId = `task-${uuidv4()}`;

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: {},
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    const result = await e3Engine.handleTaskFailure({
      event_id: `evt-${uuidv4()}`,
      event_type: 'task.attempt_failed',
      task_id: taskId,
      worker_id: 'wrk-test',
      assignment_id: `asgn-${uuidv4()}`,
      attempt_number: 1,
      failure: { code: 'INVALID_INPUT', message: 'bad payload', retryable: false },
      occurred_at: new Date().toISOString(),
      correlation_id: `corr-${uuidv4()}`,
    });

    expect(result.outcome).toBe('TERMINAL_FAILURE');

    const status = await e4Engine.getTaskStatus(taskId);
    expect(status?.status).toBe('FAILED');

    // Cleanup
    await cleanupTask(taskId);
  });
});
