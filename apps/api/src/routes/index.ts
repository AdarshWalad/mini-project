/**
 * API Routes — All four engines + dashboard endpoints
 */

import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { e1Engine } from '../engines/e1-job-queue/engine.js';
import { e2Engine } from '../engines/e2-worker-coordination/engine.js';
import { e3Engine } from '../engines/e3-failure-recovery/engine.js';
import { e4Engine } from '../engines/e4-result-status/engine.js';
import { config } from '../config/index.js';
import { loggers } from '../database/logger.js';
import { prisma } from '../database/prisma.js';

const log = loggers.api;

// ============================================================
// Validation Schemas
// ============================================================

const TaskSubmitSchema = z.object({
  task_type: z.enum(['ADDITION', 'TEXT_PROCESSING', 'DATA_PROCESSING', 'FAIL_ONCE', 'ALWAYS_FAIL']),
  payload: z.record(z.unknown()),
  priority: z.number().int().min(1).max(10).optional().default(5),
  idempotency_key: z.string().optional(),
  delay_ms: z.number().int().min(0).optional().default(0),
});

const WorkerRegisterSchema = z.object({
  worker_id: z.string().min(1),
  worker_name: z.string().min(1),
  concurrency_limit: z.number().int().min(1).max(20).optional().default(3),
});

const TaskFailedEventSchema = z.object({
  event_id: z.string().min(1),
  event_type: z.literal('task.attempt_failed'),
  task_id: z.string().min(1),
  worker_id: z.string().optional(),
  assignment_id: z.string().optional(),
  attempt_number: z.number().int().min(1),
  failure: z.object({
    code: z.string().min(1),
    message: z.string().min(1),
    retryable: z.boolean(),
  }),
  occurred_at: z.string(),
  correlation_id: z.string().optional(),
});

const WorkerUnavailableSchema = z.object({
  event_id: z.string().min(1),
  event_type: z.literal('worker.unavailable'),
  worker_id: z.string().min(1),
  reason: z.string().min(1),
  last_heartbeat_at: z.string(),
  occurred_at: z.string(),
  correlation_id: z.string().optional(),
});

const TaskStartedSchema = z.object({
  task_id: z.string().min(1),
  worker_id: z.string().min(1),
  assignment_id: z.string().min(1),
  attempt_number: z.number().int().min(1),
});

const TaskCompletedSchema = z.object({
  task_id: z.string().min(1),
  assignment_id: z.string().min(1),
  attempt_number: z.number().int().min(1),
  worker_id: z.string().min(1),
  result: z.unknown(),
  started_at: z.string(),
});

const TaskFailedWorkerSchema = z.object({
  task_id: z.string().min(1),
  assignment_id: z.string().min(1),
  attempt_number: z.number().int().min(1),
  worker_id: z.string().min(1),
  failure: z.object({
    code: z.string().min(1),
    message: z.string().min(1),
    retryable: z.boolean(),
  }),
  started_at: z.string(),
});

export async function registerRoutes(fastify: FastifyInstance) {

  // ============================================================
  // Health Check
  // ============================================================

  fastify.get('/health', async () => ({
    status: 'healthy',
    timestamp: new Date().toISOString(),
    engines: { e1: 'running', e2: 'running', e3: 'running', e4: 'running' },
  }));

  // ============================================================
  // E1 — Job Queue & Task Submission
  // ============================================================

  // Submit a new task
  fastify.post('/api/tasks', async (request, reply) => {
    try {
      const body = TaskSubmitSchema.parse(request.body);
      const result = await e1Engine.submitTask(body);
      return reply.status(201).send(result);
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Validation error', details: err.errors });
      }
      log.error({ error: err }, `Task submission error: ${err.message}`);
      return reply.status(500).send({ error: err.message });
    }
  });

  // Get current queue
  fastify.get('/api/queue', async (request, reply) => {
    const queue = await e1Engine.getQueue();
    return reply.send({ queue, count: queue.length });
  });

  // Get queue statistics
  fastify.get('/api/queue/stats', async (request, reply) => {
    const stats = await e1Engine.getQueueStats();
    return reply.send(stats);
  });

  // Get assignments for a task
  fastify.get('/api/tasks/:taskId/assignments', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const assignments = await e1Engine.getTaskAssignments(taskId);
    return reply.send({ assignments });
  });

  // Worker polls for active tasks
  fastify.get('/api/workers/:workerId/tasks', async (request, reply) => {
    const { workerId } = request.params as { workerId: string };
    const tasks = await e1Engine.getActiveTasksForWorker(workerId);
    return reply.send({ tasks });
  });

  // Get assignment with task details
  fastify.get('/api/assignments/:assignmentId', async (request, reply) => {
    const { assignmentId } = request.params as { assignmentId: string };
    const result = await e1Engine.getAssignmentWithTask(assignmentId);
    if (!result) return reply.status(404).send({ error: 'Assignment not found' });
    return reply.send(result);
  });

  // Acknowledge assignment receipt
  fastify.post('/api/assignments/:assignmentId/acknowledge', async (request, reply) => {
    const { assignmentId } = request.params as { assignmentId: string };
    const { worker_id } = request.body as { worker_id: string };
    const result = await e1Engine.acknowledgeAssignment(assignmentId, worker_id);
    return reply.send(result);
  });

  // Renew assignment lease
  fastify.post('/api/assignments/:assignmentId/renew', async (request, reply) => {
    const { assignmentId } = request.params as { assignmentId: string };
    const { worker_id } = request.body as { worker_id: string };
    const result = await e1Engine.renewLease(assignmentId, worker_id);
    if (!result.success) return reply.status(400).send({ error: 'Could not renew lease' });
    return reply.send(result);
  });

  // Complete assignment
  fastify.post('/api/assignments/:assignmentId/complete', async (request, reply) => {
    const { assignmentId } = request.params as { assignmentId: string };
    const { worker_id } = request.body as { worker_id: string };
    await e1Engine.completeAssignment(assignmentId, worker_id);
    return reply.send({ success: true });
  });

  // Fail assignment
  fastify.post('/api/assignments/:assignmentId/fail', async (request, reply) => {
    const { assignmentId } = request.params as { assignmentId: string };
    const { worker_id } = request.body as { worker_id: string };
    await e1Engine.failAssignment(assignmentId, worker_id);
    return reply.send({ success: true });
  });

  // Internal: trigger dispatch
  fastify.post('/api/internal/dispatch', async (request, reply) => {
    const dispatched = await e1Engine.dispatchNext();
    return reply.send({ dispatched });
  });

  // Internal: re-queue a task (called by E3)
  fastify.post('/api/internal/tasks/:taskId/requeue', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const body = request.body as any;
    const result = await e1Engine.requeueTask({ ...body, task_id: taskId });
    return reply.send(result);
  });

  // ============================================================
  // E2 — Worker Coordination
  // ============================================================

  // Register a worker
  fastify.post('/api/workers/register', async (request, reply) => {
    try {
      const body = WorkerRegisterSchema.parse(request.body);
      const worker = await e2Engine.registerWorker(body);
      return reply.status(201).send(worker);
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Validation error', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Send heartbeat
  fastify.post('/api/workers/:workerId/heartbeat', async (request, reply) => {
    const { workerId } = request.params as { workerId: string };
    const result = await e2Engine.receiveHeartbeat(workerId);
    if (!result.accepted) return reply.status(404).send({ error: 'Worker not found' });
    return reply.send({ accepted: true, timestamp: new Date().toISOString() });
  });

  // Get all workers
  fastify.get('/api/workers', async (request, reply) => {
    const workers = await e2Engine.getAllWorkers();
    return reply.send({ workers, count: workers.length });
  });

  // Get available workers
  fastify.get('/api/workers/available', async (request, reply) => {
    const workers = await e2Engine.getAvailableWorkers();
    return reply.send({ workers, count: workers.length });
  });

  // Get specific worker
  fastify.get('/api/workers/:workerId', async (request, reply) => {
    const { workerId } = request.params as { workerId: string };
    const worker = await e2Engine.getWorkerStatus(workerId);
    if (!worker) return reply.status(404).send({ error: 'Worker not found' });
    return reply.send(worker);
  });

  // Get worker status
  fastify.get('/api/workers/:workerId/status', async (request, reply) => {
    const { workerId } = request.params as { workerId: string };
    const worker = await e2Engine.getWorkerStatus(workerId);
    if (!worker) return reply.status(404).send({ error: 'Worker not found' });
    return reply.send({ worker_id: workerId, status: worker.worker_status, last_heartbeat_at: worker.last_heartbeat_at });
  });

  // Deregister a worker
  fastify.delete('/api/workers/:workerId', async (request, reply) => {
    const { workerId } = request.params as { workerId: string };
    await e2Engine.deregisterWorker(workerId);
    return reply.send({ success: true });
  });

  // Demo: simulate worker failure
  fastify.post('/api/workers/:workerId/simulate-failure', async (request, reply) => {
    if (!config.api.demoMode) {
      return reply.status(403).send({ error: 'Only available in demo mode' });
    }
    const { workerId } = request.params as { workerId: string };
    await e2Engine.simulateWorkerFailure(workerId);
    return reply.send({ success: true, message: `Worker ${workerId} marked as unavailable` });
  });

  // ============================================================
  // E3 — Failure Recovery
  // ============================================================

  // Receive task failure event
  fastify.post('/api/events/task-failure', async (request, reply) => {
    try {
      const event = TaskFailedEventSchema.parse(request.body);
      const result = await e3Engine.handleTaskFailure(event as any);
      return reply.send(result);
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Invalid event payload', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Receive worker-unavailable event
  fastify.post('/api/events/worker-unavailable', async (request, reply) => {
    try {
      const event = WorkerUnavailableSchema.parse(request.body);
      const results = await e3Engine.handleWorkerUnavailable(event as any);
      return reply.send({ results });
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Invalid event payload', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Get recovery history
  fastify.get('/api/recovery/history', async (request, reply) => {
    const history = await e3Engine.getRecoveryHistory();
    return reply.send({ history, count: history.length });
  });

  // Get recovery info for a task
  fastify.get('/api/recovery/:taskId', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const recovery = await e3Engine.getTaskRecovery(taskId);
    return reply.send({ recovery, task_id: taskId });
  });

  // ============================================================
  // E4 — Result & Status
  // ============================================================

  // Get all tasks
  fastify.get('/api/tasks', async (request, reply) => {
    const { status } = request.query as { status?: string };
    const tasks = await e4Engine.getAllTasks(
      status ? { status: status as any } : undefined
    );
    return reply.send({ tasks, count: tasks.length });
  });

  // Get task status
  fastify.get('/api/tasks/:taskId', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const task = await e4Engine.getTaskStatus(taskId);
    if (!task) return reply.status(404).send({ error: 'Task not found' });
    return reply.send(task);
  });

  // Get task status (shorthand)
  fastify.get('/api/tasks/:taskId/status', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const task = await e4Engine.getTaskStatus(taskId);
    if (!task) return reply.status(404).send({ error: 'Task not found' });
    return reply.send({ task_id: taskId, status: task.status, current_attempt: task.current_attempt });
  });

  // Get task attempt history
  fastify.get('/api/tasks/:taskId/attempts', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const attempts = await e4Engine.getTaskAttemptHistory(taskId);
    return reply.send({ attempts, task_id: taskId });
  });

  // Get task result
  fastify.get('/api/tasks/:taskId/result', async (request, reply) => {
    const { taskId } = request.params as { taskId: string };
    const result = await e4Engine.getTaskResult(taskId);
    if (!result) return reply.status(404).send({ error: 'Result not found' });
    return reply.send(result);
  });

  // Record task started (called by worker)
  fastify.post('/api/events/task-started', async (request, reply) => {
    try {
      const body = TaskStartedSchema.parse(request.body);
      await e4Engine.recordTaskStarted(body);
      return reply.send({ success: true });
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Validation error', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Record task completed (called by worker)
  fastify.post('/api/events/task-completed', async (request, reply) => {
    try {
      const body = TaskCompletedSchema.parse(request.body);
      await e4Engine.recordTaskCompleted({
        task_id: body.task_id,
        assignment_id: body.assignment_id,
        attempt_number: body.attempt_number,
        worker_id: body.worker_id,
        result: body.result,
        started_at: new Date(body.started_at),
      });

      // Complete assignment in E1
      await e1Engine.completeAssignment(body.assignment_id, body.worker_id);

      return reply.send({ success: true });
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Validation error', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Record task failed (called by worker)
  fastify.post('/api/events/task-failed', async (request, reply) => {
    try {
      const body = TaskFailedWorkerSchema.parse(request.body);
      await e4Engine.recordTaskFailure({
        task_id: body.task_id,
        assignment_id: body.assignment_id,
        attempt_number: body.attempt_number,
        worker_id: body.worker_id,
        failure: body.failure,
        started_at: new Date(body.started_at),
      });

      // Fail assignment in E1 (releases worker slot)
      await e1Engine.failAssignment(body.assignment_id, body.worker_id);

      // Send failure event to E3 for recovery processing
      const e3Event = {
        event_id: `evt-worker-fail-${body.assignment_id}-${Date.now()}`,
        event_type: 'task.attempt_failed' as const,
        task_id: body.task_id,
        worker_id: body.worker_id,
        assignment_id: body.assignment_id,
        attempt_number: body.attempt_number,
        failure: body.failure,
        occurred_at: new Date().toISOString(),
        correlation_id: `corr-${body.task_id}`,
      };

      e3Engine.handleTaskFailure(e3Event).catch((err) => {
        log.error({ error: err, task_id: body.task_id }, 'E3 recovery error after task failure');
      });

      return reply.send({ success: true });
    } catch (err: any) {
      if (err.name === 'ZodError') {
        return reply.status(400).send({ error: 'Validation error', details: err.errors });
      }
      return reply.status(500).send({ error: err.message });
    }
  });

  // Record recovery status update (called by E3 internally — also exposed for external use)
  fastify.post('/api/events/recovery', async (request, reply) => {
    const { task_id, status, next_attempt, failure_reason } = request.body as any;
    await e4Engine.updateTaskStatus({ task_id, status, next_attempt, failure_reason });
    return reply.send({ success: true });
  });

  // ============================================================
  // Dashboard APIs
  // ============================================================

  // Dashboard summary (all engines combined)
  fastify.get('/api/dashboard/summary', async (request, reply) => {
    const [taskStats, workerStats, recoveryStats, queueStats] = await Promise.all([
      e4Engine.getTaskStats(),
      e2Engine.getWorkerStats(),
      e3Engine.getRecoveryStats(),
      e1Engine.getQueueStats(),
    ]);

    return reply.send({
      tasks: {
        total: taskStats.total,
        waiting: taskStats.waiting,
        running: taskStats.running,
        completed: taskStats.completed,
        failed: taskStats.failed,
        queue_depth: queueStats.queue_depth,
      },
      workers: workerStats,
      recovery: {
        total_retries: recoveryStats.total_retries,
        terminal_failures: recoveryStats.terminal_failures,
      },
      performance: {
        avg_execution_ms: taskStats.avg_execution_ms,
      },
    });
  });

  // Recent system events (from outbox + worker events)
  fastify.get('/api/dashboard/events', async (request, reply) => {
    const [workerEvents, outboxEvents] = await Promise.all([
      prisma.workerEvent.findMany({
        orderBy: { createdAt: 'desc' },
        take: 50,
      }),
      prisma.outboxEvent.findMany({
        orderBy: { createdAt: 'desc' },
        take: 50,
      }),
    ]);

    const events = [
      ...workerEvents.map((e) => ({
        id: e.id,
        event_type: e.eventType,
        worker_id: e.workerId,
        message: `${e.eventType} — worker: ${e.workerId}`,
        timestamp: e.createdAt.toISOString(),
        metadata: e.payload,
      })),
      ...outboxEvents.map((e) => ({
        id: e.id,
        event_type: e.eventType,
        task_id: e.aggregateId,
        message: `${e.eventType} — task: ${e.aggregateId}`,
        timestamp: e.createdAt.toISOString(),
        metadata: e.payload,
      })),
    ]
      .sort((a, b) => b.timestamp.localeCompare(a.timestamp))
      .slice(0, 100);

    return reply.send({ events, count: events.length });
  });

  // Recovery metrics for dashboard
  fastify.get('/api/dashboard/recovery', async (request, reply) => {
    const [stats, history] = await Promise.all([
      e3Engine.getRecoveryStats(),
      e3Engine.getRecoveryHistory(20),
    ]);
    return reply.send({ stats, recent: history });
  });

  // ============================================================
  // Demo Controls (only in demo mode)
  // ============================================================

  fastify.post('/api/demo/submit-task', async (request, reply) => {
    if (!config.api.demoMode) {
      return reply.status(403).send({ error: 'Demo mode not enabled' });
    }

    const { type = 'ADDITION' } = request.body as { type?: string };

    const payloads: Record<string, any> = {
      ADDITION: { operation: 'sum', values: [10, 20, 30] },
      TEXT_PROCESSING: { operation: 'uppercase', text: 'hello distributed world' },
      DATA_PROCESSING: { operation: 'filter', data: [1, 2, 3, 4, 5], predicate: 'even' },
      FAIL_ONCE: { fail_on_attempt: 1, then_succeed: true },
      ALWAYS_FAIL: { always_fail: true, error_code: 'SIMULATED_ERROR' },
    };

    const result = await e1Engine.submitTask({
      task_type: type as any,
      payload: payloads[type] ?? payloads.ADDITION,
    });

    return reply.send(result);
  });

  // Server-Sent Events for real-time dashboard updates
  fastify.get('/api/events/stream', {
    handler: async (request, reply) => {
      reply.raw.setHeader('Content-Type', 'text/event-stream');
      reply.raw.setHeader('Cache-Control', 'no-cache');
      reply.raw.setHeader('Connection', 'keep-alive');
      reply.raw.setHeader('Access-Control-Allow-Origin', config.api.corsOrigin);

      const send = (data: unknown) => {
        reply.raw.write(`data: ${JSON.stringify(data)}\n\n`);
      };

      // Send initial state
      const summary = await Promise.all([
        e4Engine.getTaskStats(),
        e2Engine.getWorkerStats(),
        e3Engine.getRecoveryStats(),
        e1Engine.getQueueStats(),
      ]);
      send({ type: 'summary', data: summary });

      // Poll and send updates every 2 seconds
      const interval = setInterval(async () => {
        try {
          const [taskStats, workerStats] = await Promise.all([
            e4Engine.getTaskStats(),
            e2Engine.getWorkerStats(),
          ]);
          send({ type: 'update', data: { taskStats, workerStats }, timestamp: new Date().toISOString() });
        } catch {
          // ignore
        }
      }, 2000);

      request.raw.on('close', () => {
        clearInterval(interval);
      });

      // Keep connection alive
      await new Promise<void>((resolve) => {
        request.raw.on('close', resolve);
      });
    },
  });

  log.info({ operation: 'registerRoutes', outcome: 'success' }, 'All API routes registered');
}
