/**
 * Engine E2 — Worker Coordination Engine
 *
 * Manages worker registration, heartbeat monitoring, availability tracking,
 * and worker failure detection. Notifies E3 when workers become unavailable.
 *
 * E2 does NOT make retry decisions or manage task queues.
 */

import { v4 as uuidv4 } from 'uuid';
import { prisma } from '../../database/prisma.js';
import { loggers } from '../../database/logger.js';
import { config } from '../../config/index.js';
import type {
  WorkerContract,
  WorkerStatus,
  WorkerUnavailableEvent,
} from '../../../../../packages/shared/src/types/index.js';

const log = loggers.e2;

type WorkerUnavailableHandler = (event: WorkerUnavailableEvent) => Promise<void>;

export class E2WorkerCoordinationEngine {
  private monitorTimer: ReturnType<typeof setInterval> | null = null;
  private unavailableHandlers: WorkerUnavailableHandler[] = [];
  private processingWorkerIds = new Set<string>(); // prevent duplicate timeout events

  /**
   * Subscribe to worker-unavailable events.
   * E3 calls this to receive failure notifications.
   */
  onWorkerUnavailable(handler: WorkerUnavailableHandler): void {
    this.unavailableHandlers.push(handler);
  }

  /**
   * Register a new worker with the system.
   * If worker already exists, updates its status to AVAILABLE.
   */
  async registerWorker(params: {
    worker_id: string;
    worker_name: string;
    concurrency_limit?: number;
  }): Promise<WorkerContract> {
    const { worker_id, worker_name, concurrency_limit = config.worker.defaultConcurrency } = params;

    const worker = await prisma.worker.upsert({
      where: { id: worker_id },
      create: {
        id: worker_id,
        name: worker_name,
        status: 'AVAILABLE',
        concurrencyLimit: concurrency_limit,
        currentAssignments: 0,
        lastHeartbeatAt: new Date(),
      },
      update: {
        name: worker_name,
        status: 'AVAILABLE',
        concurrencyLimit: concurrency_limit,
        currentAssignments: 0,
        lastHeartbeatAt: new Date(),
        disconnectedAt: null,
      },
    });

    // Emit worker-registered event
    await this._emitWorkerEvent(worker_id, 'worker.registered', {
      worker_id,
      worker_name,
      concurrency_limit,
    });

    log.info(
      { worker_id, worker_name, concurrency_limit, operation: 'registerWorker', outcome: 'registered' },
      `Worker registered: ${worker_id} (${worker_name}, concurrency=${concurrency_limit})`
    );

    return this._workerToContract(worker);
  }

  /**
   * Process a heartbeat from a worker.
   * Updates last_heartbeat_at and transitions status back to AVAILABLE if appropriate.
   */
  async receiveHeartbeat(worker_id: string): Promise<{ accepted: boolean }> {
    const worker = await prisma.worker.findUnique({ where: { id: worker_id } });

    if (!worker) {
      log.warn({ worker_id, operation: 'receiveHeartbeat', outcome: 'not_found' },
        `Heartbeat from unknown worker: ${worker_id}`);
      return { accepted: false };
    }

    // Determine new status: if currently UNAVAILABLE and coming back, set AVAILABLE
    // But only if no active overloaded assignments
    const activeReservations = await prisma.workerReservation.count({
      where: { workerId: worker_id, status: 'ACTIVE' },
    });

    let newStatus: 'AVAILABLE' | 'BUSY' = activeReservations >= worker.concurrencyLimit ? 'BUSY' : 'AVAILABLE';
    if (activeReservations > 0 && activeReservations < worker.concurrencyLimit) {
      newStatus = 'AVAILABLE'; // Has capacity
    } else if (activeReservations >= worker.concurrencyLimit) {
      newStatus = 'BUSY';
    }

    const wasUnavailable = worker.status === 'UNAVAILABLE' || worker.status === 'DISCONNECTED';

    await prisma.worker.update({
      where: { id: worker_id },
      data: {
        lastHeartbeatAt: new Date(),
        status: wasUnavailable ? 'AVAILABLE' : newStatus,
        currentAssignments: activeReservations,
        disconnectedAt: null,
      },
    });

    if (wasUnavailable) {
      log.info({ worker_id, operation: 'receiveHeartbeat', outcome: 'reconnected' },
        `Worker reconnected: ${worker_id}`);
    }

    return { accepted: true };
  }

  /**
   * Get all available workers that can accept new tasks.
   */
  async getAvailableWorkers(): Promise<WorkerContract[]> {
    const workers = await prisma.worker.findMany({
      where: { status: 'AVAILABLE' },
      orderBy: { currentAssignments: 'asc' },
    });
    return workers.map(this._workerToContract);
  }

  /**
   * Check if a specific worker can accept a new assignment.
   */
  async isWorkerAvailable(worker_id: string): Promise<boolean> {
    const worker = await prisma.worker.findUnique({ where: { id: worker_id } });
    if (!worker || worker.status !== 'AVAILABLE') return false;
    return worker.currentAssignments < worker.concurrencyLimit;
  }

  /**
   * Get worker status.
   */
  async getWorkerStatus(worker_id: string): Promise<WorkerContract | null> {
    const worker = await prisma.worker.findUnique({ where: { id: worker_id } });
    if (!worker) return null;
    return this._workerToContract(worker);
  }

  /**
   * Atomically acquire a worker slot for an assignment.
   * Uses a database transaction to prevent concurrent over-reservation.
   */
  async tryAcquireWorker(worker_id: string, assignment_id: string): Promise<boolean> {
    try {
      const result = await prisma.$transaction(async (tx) => {
        // Lock the worker row with FOR UPDATE to prevent race conditions
        const rows = await tx.$queryRaw<any[]>`
          SELECT id, status, concurrency_limit, current_assignments
          FROM workers
          WHERE id = ${worker_id} AND status = 'AVAILABLE'
          FOR UPDATE
        `;

        if (!rows || rows.length === 0) {
          return false;
        }

        const worker = rows[0];
        const activeCount = await tx.workerReservation.count({
          where: { workerId: worker_id, status: 'ACTIVE' },
        });

        if (activeCount >= worker.concurrency_limit) {
          await tx.worker.update({
            where: { id: worker_id },
            data: { status: 'BUSY' },
          });
          return false;
        }

        // Create reservation
        await tx.workerReservation.create({
          data: {
            workerId: worker_id,
            assignmentId: assignment_id,
            status: 'ACTIVE',
          },
        });

        // Update current assignment count
        const newCount = activeCount + 1;
        await tx.worker.update({
          where: { id: worker_id },
          data: {
            currentAssignments: newCount,
            status: newCount >= worker.concurrency_limit ? 'BUSY' : 'AVAILABLE',
          },
        });

        return true;
      });

      if (result) {
        log.info({ worker_id, assignment_id, operation: 'tryAcquireWorker', outcome: 'acquired' },
          `Worker reserved: ${worker_id} for ${assignment_id}`);
      }

      return result;
    } catch (err) {
      log.error({ worker_id, assignment_id, error: err, operation: 'tryAcquireWorker', outcome: 'error' },
        `Failed to acquire worker: ${worker_id}`);
      return false;
    }
  }

  /**
   * Release a worker slot when an assignment completes or fails.
   */
  async releaseWorker(worker_id: string, assignment_id: string): Promise<void> {
    try {
      await prisma.$transaction(async (tx) => {
        const reservation = await tx.workerReservation.findUnique({
          where: { assignmentId: assignment_id },
        });

        if (!reservation || reservation.status !== 'ACTIVE') {
          return; // Already released
        }

        await tx.workerReservation.update({
          where: { assignmentId: assignment_id },
          data: { status: 'RELEASED', releasedAt: new Date() },
        });

        const worker = await tx.worker.findUnique({ where: { id: worker_id } });
        if (worker) {
          const activeCount = await tx.workerReservation.count({
            where: { workerId: worker_id, status: 'ACTIVE' },
          });
          await tx.worker.update({
            where: { id: worker_id },
            data: {
              currentAssignments: activeCount,
              status: worker.status === 'DISCONNECTED' || worker.status === 'UNAVAILABLE'
                ? worker.status
                : activeCount < worker.concurrencyLimit ? 'AVAILABLE' : 'BUSY',
            },
          });
        }
      });

      log.info({ worker_id, assignment_id, operation: 'releaseWorker', outcome: 'released' },
        `Worker released: ${worker_id} from ${assignment_id}`);
    } catch (err) {
      log.error({ worker_id, assignment_id, error: err, operation: 'releaseWorker', outcome: 'error' },
        `Failed to release worker: ${worker_id}`);
    }
  }

  /**
   * Deregister a worker (graceful shutdown).
   */
  async deregisterWorker(worker_id: string): Promise<void> {
    await prisma.worker.update({
      where: { id: worker_id },
      data: { status: 'DISCONNECTED', disconnectedAt: new Date() },
    });

    log.info({ worker_id, operation: 'deregisterWorker', outcome: 'disconnected' },
      `Worker deregistered: ${worker_id}`);
  }

  /**
   * Get all workers.
   */
  async getAllWorkers(): Promise<WorkerContract[]> {
    const workers = await prisma.worker.findMany({
      orderBy: { registeredAt: 'desc' },
    });
    return workers.map(this._workerToContract);
  }

  /**
   * Get workers by status.
   */
  async getWorkersByStatus(status: WorkerStatus): Promise<WorkerContract[]> {
    const workers = await prisma.worker.findMany({
      where: { status },
    });
    return workers.map(this._workerToContract);
  }

  /**
   * Stop a specific worker's heartbeat simulation (demo/test only).
   */
  async simulateWorkerFailure(worker_id: string): Promise<void> {
    if (!config.api.demoMode) {
      throw new Error('Fault injection only allowed in demo mode');
    }

    // Mark worker as unavailable and trigger E3 event
    await this._markWorkerUnavailable(worker_id, 'SIMULATED_FAILURE');
    log.info({ worker_id, operation: 'simulateWorkerFailure' }, `Worker failure simulated: ${worker_id}`);
  }

  /**
   * Start the background heartbeat monitor.
   */
  startMonitor(): void {
    if (this.monitorTimer) return;

    this.monitorTimer = setInterval(
      () => this._checkHeartbeats(),
      config.worker.monitorIntervalMs
    );

    log.info({ operation: 'startMonitor' },
      `E2 heartbeat monitor started (interval=${config.worker.monitorIntervalMs}ms, timeout=${config.worker.heartbeatTimeoutMs}ms)`);
  }

  /**
   * Stop the heartbeat monitor.
   */
  stopMonitor(): void {
    if (this.monitorTimer) {
      clearInterval(this.monitorTimer);
      this.monitorTimer = null;
    }
    log.info({ operation: 'stopMonitor' }, 'E2 heartbeat monitor stopped');
  }

  /**
   * Background: check for workers that have not sent heartbeats within timeout.
   */
  private async _checkHeartbeats(): Promise<void> {
    const timeoutThreshold = new Date(Date.now() - config.worker.heartbeatTimeoutMs);

    const timedOutWorkers = await prisma.worker.findMany({
      where: {
        status: { in: ['AVAILABLE', 'BUSY'] },
        lastHeartbeatAt: { lt: timeoutThreshold },
      },
    });

    for (const worker of timedOutWorkers) {
      if (this.processingWorkerIds.has(worker.id)) continue;
      this.processingWorkerIds.add(worker.id);

      try {
        await this._markWorkerUnavailable(worker.id, 'HEARTBEAT_TIMEOUT', worker.lastHeartbeatAt);
      } finally {
        this.processingWorkerIds.delete(worker.id);
      }
    }
  }

  /**
   * Mark a worker as unavailable and emit event for E3.
   */
  private async _markWorkerUnavailable(
    worker_id: string,
    reason: string,
    lastHeartbeatAt?: Date
  ): Promise<void> {
    const worker = await prisma.worker.findUnique({ where: { id: worker_id } });
    if (!worker) return;

    // Don't emit duplicate unavailable events if already unavailable
    if (worker.status === 'UNAVAILABLE' || worker.status === 'DISCONNECTED') return;

    const correlationId = `corr-worker-${worker_id}-${Date.now()}`;
    const eventId = `evt-unavailable-${worker_id}-${Date.now()}`;
    const occurredAt = new Date().toISOString();

    await prisma.$transaction(async (tx) => {
      // Update worker status
      await tx.worker.update({
        where: { id: worker_id },
        data: { status: 'UNAVAILABLE' },
      });

      // Create worker event in outbox
      await tx.workerEvent.create({
        data: {
          workerId: worker_id,
          eventType: 'worker.unavailable',
          payload: {
            event_id: eventId,
            event_type: 'worker.unavailable',
            worker_id,
            reason,
            last_heartbeat_at: (lastHeartbeatAt ?? worker.lastHeartbeatAt).toISOString(),
            occurred_at: occurredAt,
            correlation_id: correlationId,
          },
          correlationId,
          publishedToE3: false,
        },
      });
    });

    log.warn(
      { worker_id, reason, operation: 'markWorkerUnavailable', outcome: 'unavailable' },
      `Worker UNAVAILABLE: ${worker_id} (${reason})`
    );

    // Publish the event to E3 handlers
    const event: WorkerUnavailableEvent = {
      event_id: eventId,
      event_type: 'worker.unavailable',
      worker_id,
      reason,
      last_heartbeat_at: (lastHeartbeatAt ?? worker.lastHeartbeatAt).toISOString(),
      occurred_at: occurredAt,
      correlation_id: correlationId,
    };

    await this._publishWorkerUnavailable(event);

    // Mark event as published
    await prisma.workerEvent.updateMany({
      where: { workerId: worker_id, publishedToE3: false, correlationId },
      data: { publishedToE3: true },
    });
  }

  /**
   * Dispatch worker-unavailable event to all registered E3 handlers.
   */
  private async _publishWorkerUnavailable(event: WorkerUnavailableEvent): Promise<void> {
    for (const handler of this.unavailableHandlers) {
      try {
        await handler(event);
      } catch (err) {
        log.error({ worker_id: event.worker_id, error: err, operation: 'publishWorkerUnavailable', outcome: 'error' },
          `E3 handler error for worker-unavailable event`);
      }
    }
  }

  private async _emitWorkerEvent(
    worker_id: string,
    eventType: string,
    payload: Record<string, unknown>
  ): Promise<void> {
    await prisma.workerEvent.create({
      data: { workerId: worker_id, eventType, payload: payload as any, publishedToE3: true },
    });
  }

  private _workerToContract(worker: any): WorkerContract {
    return {
      worker_id: worker.id,
      worker_name: worker.name,
      worker_status: worker.status as WorkerStatus,
      registered_at: worker.registeredAt.toISOString(),
      last_heartbeat_at: worker.lastHeartbeatAt.toISOString(),
      concurrency_limit: worker.concurrencyLimit,
      current_active_assignments: worker.currentAssignments,
    };
  }

  /**
   * Get dashboard worker stats.
   */
  async getWorkerStats(): Promise<{
    total: number;
    available: number;
    busy: number;
    unavailable: number;
    disconnected: number;
  }> {
    const counts = await prisma.worker.groupBy({
      by: ['status'],
      _count: { id: true },
    });

    const statusMap: Record<string, number> = {};
    for (const row of counts) {
      statusMap[row.status] = row._count.id;
    }

    return {
      total: Object.values(statusMap).reduce((a, b) => a + b, 0),
      available: statusMap['AVAILABLE'] ?? 0,
      busy: statusMap['BUSY'] ?? 0,
      unavailable: statusMap['UNAVAILABLE'] ?? 0,
      disconnected: statusMap['DISCONNECTED'] ?? 0,
    };
  }
}

// Singleton instance
export const e2Engine = new E2WorkerCoordinationEngine();
