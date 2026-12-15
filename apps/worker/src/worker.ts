/**
 * Worker Process — Distributed Task Executor
 * 
 * Responsibilities:
 * 1. Register with E2
 * 2. Send periodic heartbeats
 * 3. Poll E1 for assignments
 * 4. Acknowledge assignments
 * 5. Notify E4 when execution starts
 * 6. Execute actual task payload
 * 7. Report results to E4
 * 8. Report failures via E4 → E3
 * 9. Renew leases for long-running tasks
 * 10. Release worker capacity through E1
 */

import path from 'path';
import dotenv from 'dotenv';
dotenv.config();
dotenv.config({ path: path.resolve(process.cwd(), '../../.env') });
dotenv.config({ path: path.resolve(process.cwd(), '../.env') });
dotenv.config({ path: path.resolve(process.cwd(), '.env') });
import pino from 'pino';
import { TaskHandlers } from './handlers/task-handlers.js';

// ============================================================
// Worker Configuration
// ============================================================

const API_BASE_URL = process.env.API_BASE_URL || 'http://localhost:3001';
const WORKER_ID = process.env.WORKER_ID || `worker-${Math.random().toString(36).substr(2, 6)}`;
const WORKER_NAME = process.env.WORKER_NAME || `Worker-${WORKER_ID}`;
const WORKER_CONCURRENCY = parseInt(process.env.WORKER_CONCURRENCY || '3');
const HEARTBEAT_INTERVAL_MS = parseInt(process.env.HEARTBEAT_INTERVAL_MS || '3000');
const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || '1000');
const LEASE_RENEWAL_INTERVAL_MS = parseInt(process.env.LEASE_RENEWAL_INTERVAL_MS || '5000');

// ============================================================
// Logger
// ============================================================

const log = pino({
  level: process.env.LOG_LEVEL || 'info',
  transport: {
    target: 'pino-pretty',
    options: {
      colorize: true,
      translateTime: 'HH:MM:ss',
      ignore: 'pid,hostname',
      messageFormat: `[WORKER:${WORKER_ID}] {msg}`,
    },
  },
});

// ============================================================
// Worker State
// ============================================================

const handlers = new TaskHandlers();
const activeAssignments = new Map<string, {
  taskId: string;
  startedAt: Date;
  leaseTimer: ReturnType<typeof setInterval> | null;
}>();

let isShuttingDown = false;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
let pollTimer: ReturnType<typeof setInterval> | null = null;

// ============================================================
// API Helpers
// ============================================================

async function apiCall(method: string, path: string, body?: unknown): Promise<any> {
  const url = `${API_BASE_URL}${path}`;
  const headers: Record<string, string> = {};
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  const response = await fetch(url, {
    method,
    headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`API error ${response.status}: ${text}`);
  }

  return response.json().catch(() => null);
}

// ============================================================
// Worker Lifecycle
// ============================================================

async function register(): Promise<void> {
  log.info({ worker_id: WORKER_ID, operation: 'register' }, `Registering with API at ${API_BASE_URL}...`);

  await apiCall('POST', '/api/workers/register', {
    worker_id: WORKER_ID,
    worker_name: WORKER_NAME,
    concurrency_limit: WORKER_CONCURRENCY,
  });

  log.info({ worker_id: WORKER_ID, operation: 'register', outcome: 'registered' },
    `Worker registered: ${WORKER_ID} (concurrency=${WORKER_CONCURRENCY})`);
}

async function sendHeartbeat(): Promise<void> {
  try {
    await apiCall('POST', `/api/workers/${WORKER_ID}/heartbeat`);
    log.debug({ worker_id: WORKER_ID, operation: 'heartbeat' }, 'Heartbeat sent');
  } catch (err) {
    log.warn({ worker_id: WORKER_ID, error: err, operation: 'heartbeat', outcome: 'error' },
      `Heartbeat failed: ${err}`);
  }
}

// ============================================================
// Task Execution
// ============================================================

async function processAssignment(assignment: any): Promise<void> {
  const { assignment_id, task_id, attempt_number } = assignment;

  if (activeAssignments.has(assignment_id)) return; // Already processing

  if (activeAssignments.size >= WORKER_CONCURRENCY) {
    log.debug({ worker_id: WORKER_ID, operation: 'processAssignment', outcome: 'at_capacity' },
      `At capacity (${activeAssignments.size}/${WORKER_CONCURRENCY}), skipping assignment`);
    return;
  }

  log.info({ worker_id: WORKER_ID, task_id, assignment_id, attempt_number, operation: 'processAssignment', outcome: 'starting' },
    `Processing assignment: ${assignment_id} (task: ${task_id}, attempt: ${attempt_number})`);

  const startedAt = new Date();
  activeAssignments.set(assignment_id, { taskId: task_id, startedAt, leaseTimer: null });

  try {
    // 1. Acknowledge receipt
    await apiCall('POST', `/api/assignments/${assignment_id}/acknowledge`, {
      worker_id: WORKER_ID,
    });
    log.info({ assignment_id, task_id, operation: 'acknowledge', outcome: 'acknowledged' },
      `Assignment acknowledged: ${assignment_id}`);

    // 2. Get task details
    const taskData = await apiCall('GET', `/api/assignments/${assignment_id}`);
    if (!taskData) {
      throw new Error(`No task data found for assignment ${assignment_id}`);
    }

    const { task } = taskData;
    const taskType: string = task.task_type;
    const payload: Record<string, unknown> = task.payload as Record<string, unknown>;

    // 3. Notify E4 that execution has started
    await apiCall('POST', '/api/events/task-started', {
      task_id,
      worker_id: WORKER_ID,
      assignment_id,
      attempt_number,
    });
    log.info({ task_id, worker_id: WORKER_ID, assignment_id, attempt_number, operation: 'taskStarted', outcome: 'running' },
      `Task RUNNING: ${task_id}`);

    // 4. Set up lease renewal for long-running tasks
    const entry = activeAssignments.get(assignment_id);
    if (entry) {
      const leaseTimer = setInterval(async () => {
        try {
          await apiCall('POST', `/api/assignments/${assignment_id}/renew`, { worker_id: WORKER_ID });
          log.debug({ assignment_id, operation: 'renewLease' }, `Lease renewed: ${assignment_id}`);
        } catch (err) {
          log.warn({ assignment_id, error: err, operation: 'renewLease', outcome: 'error' },
            `Lease renewal failed: ${err}`);
        }
      }, LEASE_RENEWAL_INTERVAL_MS);
      entry.leaseTimer = leaseTimer;
    }

    // 5. Execute the actual task
    const result = await handlers.execute(taskType, payload, task_id, attempt_number);

    // 6. Clear lease renewal
    clearLeaseTimer(assignment_id);

    // 7. Record completion in E4
    await apiCall('POST', '/api/events/task-completed', {
      task_id,
      assignment_id,
      attempt_number,
      worker_id: WORKER_ID,
      result: result.output,
      started_at: startedAt.toISOString(),
    });

    log.info(
      { task_id, worker_id: WORKER_ID, assignment_id, attempt_number, duration_ms: result.duration_ms, operation: 'taskCompleted', outcome: 'completed' },
      `Task COMPLETED: ${task_id} (${result.duration_ms}ms)`
    );

  } catch (err: any) {
    // Task execution failed
    clearLeaseTimer(assignment_id);

    const failureCode = extractFailureCode(err.message);
    const isRetryable = !['INVALID_INPUT', 'UNSUPPORTED_OPERATION', 'VALIDATION_ERROR'].includes(failureCode);

    log.error(
      { task_id, worker_id: WORKER_ID, assignment_id, attempt_number, failure_code: failureCode, operation: 'taskFailed', outcome: 'failed' },
      `Task FAILED: ${task_id} — ${err.message}`
    );

    try {
      await apiCall('POST', '/api/events/task-failed', {
        task_id,
        assignment_id,
        attempt_number,
        worker_id: WORKER_ID,
        failure: {
          code: failureCode,
          message: err.message,
          retryable: isRetryable,
        },
        started_at: startedAt.toISOString(),
      });
    } catch (reportErr) {
      log.error({ task_id, error: reportErr, operation: 'reportFailure' },
        `Failed to report task failure: ${reportErr}`);
    }
  } finally {
    activeAssignments.delete(assignment_id);
  }
}

function clearLeaseTimer(assignmentId: string): void {
  const entry = activeAssignments.get(assignmentId);
  if (entry?.leaseTimer) {
    clearInterval(entry.leaseTimer);
    entry.leaseTimer = null;
  }
}

function extractFailureCode(message: string): string {
  const match = message.match(/^([A-Z_]+):/);
  return match ? match[1] : 'EXECUTION_ERROR';
}

// ============================================================
// Poll for Work
// ============================================================

async function pollForWork(): Promise<void> {
  if (isShuttingDown) return;
  if (activeAssignments.size >= WORKER_CONCURRENCY) return;

  try {
    const data = await apiCall('GET', `/api/workers/${WORKER_ID}/tasks`);
    const tasks: any[] = data?.tasks ?? [];

    for (const assignment of tasks) {
      if (activeAssignments.size >= WORKER_CONCURRENCY) break;
      // Process each assignment concurrently (up to concurrency limit)
      processAssignment(assignment).catch((err) => {
        log.error({ assignment_id: assignment.assignment_id, error: err },
          `Unhandled error processing assignment: ${err}`);
      });
    }
  } catch (err) {
    log.debug({ error: err, operation: 'pollForWork', outcome: 'error' },
      `Poll error (will retry): ${err}`);
  }
}

// ============================================================
// Worker Main
// ============================================================

async function main(): Promise<void> {
  log.info({ worker_id: WORKER_ID, operation: 'startup' },
    `Worker starting: ${WORKER_ID} at ${API_BASE_URL}`);

  // Wait for API to be available
  let connected = false;
  for (let i = 0; i < 20; i++) {
    try {
      await apiCall('GET', '/health');
      connected = true;
      break;
    } catch {
      log.info({ worker_id: WORKER_ID, operation: 'waitForAPI' },
        `Waiting for API... (attempt ${i + 1}/20)`);
      await sleep(2000);
    }
  }

  if (!connected) {
    log.error({ worker_id: WORKER_ID }, 'Could not connect to API after 20 attempts. Exiting.');
    process.exit(1);
  }

  // Register worker
  await register();

  // Start heartbeat
  heartbeatTimer = setInterval(sendHeartbeat, HEARTBEAT_INTERVAL_MS);
  log.info({ worker_id: WORKER_ID, interval_ms: HEARTBEAT_INTERVAL_MS, operation: 'heartbeat' },
    `Heartbeat started (interval: ${HEARTBEAT_INTERVAL_MS}ms)`);

  // Start polling for work
  pollTimer = setInterval(pollForWork, POLL_INTERVAL_MS);
  log.info({ worker_id: WORKER_ID, interval_ms: POLL_INTERVAL_MS, operation: 'polling' },
    `Polling for tasks (interval: ${POLL_INTERVAL_MS}ms)`);

  log.info({ worker_id: WORKER_ID, operation: 'startup', outcome: 'ready' },
    `Worker ${WORKER_ID} ready — concurrency: ${WORKER_CONCURRENCY}`);

  // Graceful shutdown
  const shutdown = async (signal: string) => {
    if (isShuttingDown) return;
    isShuttingDown = true;
    log.info({ worker_id: WORKER_ID, signal, operation: 'shutdown' },
      `Worker shutting down (${signal})...`);

    if (heartbeatTimer) clearInterval(heartbeatTimer);
    if (pollTimer) clearInterval(pollTimer);

    // Clear all active lease timers
    for (const [assignmentId] of activeAssignments) {
      clearLeaseTimer(assignmentId);
    }

    // Deregister from E2
    try {
      await apiCall('DELETE', `/api/workers/${WORKER_ID}`);
      log.info({ worker_id: WORKER_ID, operation: 'deregister', outcome: 'deregistered' },
        `Worker deregistered: ${WORKER_ID}`);
    } catch {
      // Best effort
    }

    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main().catch((err) => {
  console.error('Worker fatal error:', err);
  process.exit(1);
});
