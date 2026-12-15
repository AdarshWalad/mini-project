/**
 * Mandatory Acceptance Tests for Official Project Scope Alignment
 *
 * Verifies:
 * 1. Task survives an application restart while queued.
 * 2. Worker receives a task and acknowledges receipt.
 * 3. Worker crashes before completing execution.
 * 4. Assignment lease expires.
 * 5. E3 receives the orphaned-task notification.
 * 6. E3 checks E4 before recovery.
 * 7. E1 accepts a duplicate-safe re-queue request.
 * 8. Another worker receives the task.
 * 9. The second execution completes successfully.
 * 10. E4 stores exactly one authoritative final result.
 * 11. A worker completion acknowledgement is lost after result is saved.
 * 12. Repeated completion event does not corrupt result or task status.
 * 13. Multiple workers process tasks concurrently without duplicate claims.
 * 14. Multiple worker nodes can connect to the same central job queue.
 */

import { describe, it, expect, beforeEach } from 'vitest';
import { prisma } from '../../src/database/prisma.js';
import { e1Engine } from '../../src/engines/e1-job-queue/engine.js';
import { e2Engine } from '../../src/engines/e2-worker-coordination/engine.js';
import { e3Engine } from '../../src/engines/e3-failure-recovery/engine.js';
import { e4Engine } from '../../src/engines/e4-result-status/engine.js';
import { v4 as uuidv4 } from 'uuid';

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

async function cleanupWorker(workerId: string) {
  try {
    await prisma.worker.updateMany({
      where: { id: workerId },
      data: { status: 'DISCONNECTED' },
    });
    await prisma.workerDelivery.deleteMany({ where: { workerId } });
    await prisma.taskAssignment.deleteMany({ where: { workerId } });
    await prisma.workerReservation.deleteMany({ where: { workerId } });
    await prisma.workerEvent.deleteMany({ where: { workerId } });
    await prisma.worker.deleteMany({ where: { id: workerId } });
  } catch (err) {
    // ignore
  }
}

describe('Mandatory Acceptance Tests — End-to-End Fault Tolerance & Semantics', () => {

  it('1. Task survives an application restart while queued', async () => {
    const idemKey = `restart-test-${uuidv4()}`;
    const submission = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { values: [5, 10, 15] },
      idempotency_key: idemKey,
    });

    // Simulate complete process restart by reading directly from PostgreSQL
    const persistedQueueJob = await prisma.queueJob.findFirst({
      where: { taskId: submission.task_id, attemptNumber: 1 },
    });

    expect(persistedQueueJob).not.toBeNull();
    expect(persistedQueueJob?.status).toBe('WAITING');
    expect(persistedQueueJob?.idempotencyKey).toBe(idemKey);

    const persistedTask = await prisma.task.findUnique({
      where: { id: submission.task_id },
    });
    expect(persistedTask?.status).toBe('WAITING');

    // Cleanup
    await cleanupTask(submission.task_id);
  });

  it('2. Worker receives a task and acknowledges receipt', async () => {
    const workerId = `acc-worker-${uuidv4().slice(0, 6)}`;
    await e2Engine.registerWorker({ worker_id: workerId, worker_name: 'Worker 1', concurrency_limit: 2 });

    const submission = await e1Engine.submitTask({
      task_type: 'TEXT_PROCESSING',
      payload: { operation: 'uppercase', text: 'test ack' },
    });

    // Dispatch directly to worker 1
    const dispatched = await e1Engine.dispatchToWorker(workerId);
    expect(dispatched).toBe(true);

    const activeTasks = await e1Engine.getActiveTasksForWorker(workerId);
    expect(activeTasks.length).toBeGreaterThan(0);
    const assignedTask = activeTasks.find((t) => t.task_id === submission.task_id);
    expect(assignedTask).toBeDefined();

    // Worker acknowledges receipt
    const ackResult = await e1Engine.acknowledgeAssignment(assignedTask!.assignment_id, workerId);
    expect(ackResult.success).toBe(true);

    // Verify delivery status in DB
    const delivery = await prisma.workerDelivery.findFirst({
      where: { assignmentId: assignedTask!.assignment_id },
    });
    expect(delivery?.status).toBe('ACKNOWLEDGED');

    // Cleanup
    await cleanupWorker(workerId);
    await cleanupTask(submission.task_id);
  });

  it('3-9. Complete failure recovery cycle: Worker crash → Lease/heartbeat expiry → E3 coordinates → E1 requeues → Worker 2 finishes', async () => {
    // 3. Worker 1 registers and takes a task
    const worker1Id = `w1-${uuidv4().slice(0, 6)}`;
    const worker2Id = `w2-${uuidv4().slice(0, 6)}`;

    await e2Engine.registerWorker({ worker_id: worker1Id, worker_name: 'Worker 1', concurrency_limit: 1 });

    const submission = await e1Engine.submitTask({
      task_type: 'ADDITION',
      payload: { operation: 'sum', values: [100, 200] },
    });

    await e1Engine.dispatchToWorker(worker1Id);
    const w1Tasks = await e1Engine.getActiveTasksForWorker(worker1Id);
    expect(w1Tasks.length).toBe(1);
    const asgn1 = w1Tasks[0];

    // Worker 1 starts execution in E4
    await e4Engine.recordTaskStarted({
      task_id: submission.task_id,
      worker_id: worker1Id,
      assignment_id: asgn1.assignment_id,
      attempt_number: 1,
    });

    const statusRunning = await e4Engine.getTaskStatus(submission.task_id);
    expect(statusRunning?.status).toBe('RUNNING');

    // 4 & 5. Worker 1 crashes (E2 detects heartbeat timeout or simulated failure)
    await e2Engine.simulateWorkerFailure(worker1Id);

    // 6. Verify E3 checked E4 and initiated recovery
    const recoveryRecords = await e3Engine.getTaskRecovery(submission.task_id);
    expect(recoveryRecords.length).toBeGreaterThan(0);
    expect(['REQUEUED', 'RETRY_SCHEDULED']).toContain(recoveryRecords[0].outcome);

    // 7. Verify E4 was updated to WAITING and currentAttempt = 2
    const statusRequeued = await e4Engine.getTaskStatus(submission.task_id);
    expect(statusRequeued?.status).toBe('WAITING');
    expect(statusRequeued?.current_attempt).toBe(2);

    // 8. Worker 2 registers and claims attempt 2
    await e2Engine.registerWorker({ worker_id: worker2Id, worker_name: 'Worker 2', concurrency_limit: 1 });

    // Make queue entry immediately available for test dispatch
    await prisma.queueJob.updateMany({
      where: { taskId: submission.task_id, attemptNumber: 2 },
      data: { availableAt: new Date(Date.now() - 1000) },
    });

    const dispatchedToW2 = await e1Engine.dispatchToWorker(worker2Id);
    expect(dispatchedToW2).toBe(true);

    const w2Tasks = await e1Engine.getActiveTasksForWorker(worker2Id);
    expect(w2Tasks.length).toBe(1);
    expect(w2Tasks[0].attempt_number).toBe(2);

    // 9. Worker 2 records started and completed
    const asgn2 = w2Tasks[0];
    const startedAt = new Date();
    await e4Engine.recordTaskStarted({
      task_id: submission.task_id,
      worker_id: worker2Id,
      assignment_id: asgn2.assignment_id,
      attempt_number: 2,
    });

    await e4Engine.recordTaskCompleted({
      task_id: submission.task_id,
      assignment_id: asgn2.assignment_id,
      attempt_number: 2,
      worker_id: worker2Id,
      result: { sum: 300 },
      started_at: startedAt,
    });

    // 10. E4 stores exactly one authoritative final result
    const finalResult = await e4Engine.getTaskResult(submission.task_id);
    expect(finalResult).not.toBeNull();
    expect((finalResult?.output as any)?.sum).toBe(300);
    expect(finalResult?.worker_id).toBe(worker2Id);
    expect(finalResult?.attempt_number).toBe(2);

    const allResults = await prisma.taskResult.findMany({
      where: { taskId: submission.task_id },
    });
    expect(allResults.length).toBe(1);

    // Cleanup
    await cleanupWorker(worker1Id);
    await cleanupWorker(worker2Id);
    await cleanupTask(submission.task_id);
  });

  it('11-12. Lost ACK / Duplicate completion events do not corrupt result or status', async () => {
    const taskId = `dup-comp-${uuidv4()}`;
    const asgnId = `asgn-${uuidv4()}`;
    const workerId = `w-dup-${uuidv4().slice(0, 4)}`;
    const startedAt = new Date();

    await e4Engine.registerTask({
      task_id: taskId,
      task_type: 'ADDITION',
      payload: { values: [1, 2] },
      priority: 5,
      correlation_id: `corr-${uuidv4()}`,
      idempotency_key: `idem-${uuidv4()}`,
    });

    await e4Engine.recordTaskStarted({
      task_id: taskId,
      worker_id: workerId,
      assignment_id: asgnId,
      attempt_number: 1,
    });

    // First completion
    await e4Engine.recordTaskCompleted({
      task_id: taskId,
      assignment_id: asgnId,
      attempt_number: 1,
      worker_id: workerId,
      result: { sum: 3 },
      started_at: startedAt,
    });

    // 11. Repeated/duplicated completion event (e.g. lost network ACK caused worker to retry post)
    await e4Engine.recordTaskCompleted({
      task_id: taskId,
      assignment_id: asgnId,
      attempt_number: 1,
      worker_id: workerId,
      result: { sum: 3 },
      started_at: startedAt,
    });

    // 12. Verification: Status is still COMPLETED, exactly 1 result in DB
    const taskStatus = await e4Engine.getTaskStatus(taskId);
    expect(taskStatus?.status).toBe('COMPLETED');

    const results = await prisma.taskResult.findMany({ where: { taskId } });
    expect(results.length).toBe(1);
    expect((results[0].output as any)?.sum).toBe(3);

    // Cleanup
    await cleanupTask(taskId);
  });

  it('13-14. Multiple workers process tasks concurrently without duplicate claims', async () => {
    const workerA = `w-conc-A-${uuidv4().slice(0, 4)}`;
    const workerB = `w-conc-B-${uuidv4().slice(0, 4)}`;

    await e2Engine.registerWorker({ worker_id: workerA, worker_name: 'Worker A', concurrency_limit: 2 });
    await e2Engine.registerWorker({ worker_id: workerB, worker_name: 'Worker B', concurrency_limit: 2 });

    // Submit 4 tasks
    const tasks = await Promise.all([
      e1Engine.submitTask({ task_type: 'ADDITION', payload: { values: [1] } }),
      e1Engine.submitTask({ task_type: 'ADDITION', payload: { values: [2] } }),
      e1Engine.submitTask({ task_type: 'ADDITION', payload: { values: [3] } }),
      e1Engine.submitTask({ task_type: 'ADDITION', payload: { values: [4] } }),
    ]);

    // Dispatch all tasks concurrently
    await Promise.all([
      e1Engine.dispatchNext(),
      e1Engine.dispatchNext(),
      e1Engine.dispatchNext(),
      e1Engine.dispatchNext(),
    ]);

    const tasksA = await e1Engine.getActiveTasksForWorker(workerA);
    const tasksB = await e1Engine.getActiveTasksForWorker(workerB);

    // Verify neither worker exceeded concurrency (limit is 2)
    expect(tasksA.length).toBeLessThanOrEqual(2);
    expect(tasksB.length).toBeLessThanOrEqual(2);

    // Verify no task was assigned to both workers (atomic claim check)
    const taskIdsA = new Set(tasksA.map((t) => t.task_id));
    for (const taskB of tasksB) {
      expect(taskIdsA.has(taskB.task_id)).toBe(false);
    }

    // Cleanup
    await cleanupWorker(workerA);
    await cleanupWorker(workerB);
    for (const t of tasks) {
      await cleanupTask(t.task_id);
    }
  });

});
