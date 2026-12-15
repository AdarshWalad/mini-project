/**
 * Shared types and contracts for the Distributed Job Queue System.
 * Used by all four engines and the worker process.
 */

// ============================================================
// Core Task Types
// ============================================================

export type TaskStatus = 'WAITING' | 'RUNNING' | 'COMPLETED' | 'FAILED';

export type TaskType =
  | 'ADDITION'
  | 'TEXT_PROCESSING'
  | 'DATA_PROCESSING'
  | 'FAIL_ONCE'
  | 'ALWAYS_FAIL';

export interface TaskContract {
  task_id: string;
  task_type: TaskType;
  payload: Record<string, unknown>;
  priority: number;
  created_at: string; // UTC ISO string
  available_at: string; // UTC ISO string
  correlation_id: string;
  idempotency_key: string;
}

export interface TaskSubmitRequest {
  task_type: TaskType;
  payload: Record<string, unknown>;
  priority?: number;
  idempotency_key?: string;
  delay_ms?: number;
}

export interface TaskSubmitResponse {
  task_id: string;
  correlation_id: string;
  idempotency_key: string;
  status: 'ACCEPTED';
  submitted_at: string;
}

// ============================================================
// Assignment Types
// ============================================================

export type AssignmentStatus =
  | 'ASSIGNED'
  | 'DISPATCHED'
  | 'ACKNOWLEDGED'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'EXPIRED'
  | 'CANCELLED';

export interface AssignmentContract {
  assignment_id: string;
  task_id: string;
  worker_id: string;
  attempt_number: number;
  assigned_at: string;
  assignment_status: AssignmentStatus;
  correlation_id: string;
  lease_expires_at: string;
}

// ============================================================
// Worker Types
// ============================================================

export type WorkerStatus = 'AVAILABLE' | 'BUSY' | 'UNAVAILABLE' | 'DISCONNECTED';

export interface WorkerContract {
  worker_id: string;
  worker_name: string;
  worker_status: WorkerStatus;
  registered_at: string;
  last_heartbeat_at: string;
  concurrency_limit: number;
  current_active_assignments: number;
}

export interface WorkerRegisterRequest {
  worker_id: string;
  worker_name: string;
  concurrency_limit?: number;
}

// ============================================================
// Recovery Types
// ============================================================

export interface FailureDetails {
  code: string;
  message: string;
  retryable: boolean;
}

export interface TaskAttemptFailedEvent {
  event_id: string;
  event_type: 'task.attempt_failed';
  task_id: string;
  worker_id: string;
  assignment_id: string;
  attempt_number: number;
  failure: FailureDetails;
  occurred_at: string;
  correlation_id: string;
}

export interface WorkerUnavailableEvent {
  event_id: string;
  event_type: 'worker.unavailable';
  worker_id: string;
  reason: string;
  last_heartbeat_at: string;
  occurred_at: string;
  correlation_id: string;
}

export type RecoveryOutcome =
  | 'REQUEUED'
  | 'TERMINAL_FAILURE'
  | 'ALREADY_COMPLETED'
  | 'DUPLICATE_EVENT'
  | 'RECOVERY_ERROR'
  | 'SKIPPED_INELIGIBLE';

export interface RecoveryResult {
  recovery_id: string;
  task_id: string;
  outcome: RecoveryOutcome;
  failed_attempt: number;
  next_attempt?: number;
  delay_ms?: number;
  available_at?: string;
  reason: string;
  correlation_id?: string;
}

// ============================================================
// Active Tasks (E1 interface for E3)
// ============================================================

export interface ActiveWorkerTask {
  task_id: string;
  worker_id: string;
  assignment_id: string;
  attempt_number: number;
  assignment_status: AssignmentStatus;
  assigned_at: string;
  correlation_id: string;
  lease_expires_at: string;
}

// ============================================================
// Re-queue Request (E3 → E1)
// ============================================================

export interface RequeueRequest {
  task_id: string;
  attempt_number: number;
  available_at: string;
  idempotency_key: string;
  reason?: string;
  correlation_id: string;
}

export interface RequeueResponse {
  accepted: boolean;
  idempotency_key: string;
  queue_job_id?: string;
  duplicate: boolean;
}

// ============================================================
// Task Status & Attempts (E4 interfaces)
// ============================================================

export interface TaskStatusRecord {
  task_id: string;
  status: TaskStatus;
  current_attempt: number;
  worker_id?: string;
  assignment_id?: string;
  submitted_at: string;
  started_at?: string;
  completed_at?: string;
  failed_at?: string;
  correlation_id: string;
  task_type: string;
  priority: number;
}

export interface TaskAttemptRecord {
  id: string;
  task_id: string;
  attempt_number: number;
  assignment_id: string;
  worker_id: string;
  status: 'RUNNING' | 'COMPLETED' | 'FAILED';
  started_at: string;
  completed_at?: string;
  duration_ms?: number;
  failure_code?: string;
  failure_message?: string;
  result_snapshot?: unknown;
}

export interface TaskResultRecord {
  task_id: string;
  assignment_id: string;
  worker_id: string;
  attempt_number: number;
  output: unknown;
  started_at: string;
  completed_at: string;
  duration_ms: number;
}

// ============================================================
// Outbox Events
// ============================================================

export interface OutboxEvent {
  id: string;
  event_type: string;
  aggregate_id: string;
  aggregate_type: string;
  payload: Record<string, unknown>;
  created_at: string;
}

// ============================================================
// Dashboard / API Response Types
// ============================================================

export interface DashboardSummary {
  tasks: {
    total: number;
    waiting: number;
    running: number;
    completed: number;
    failed: number;
    queue_depth: number;
  };
  workers: {
    total: number;
    available: number;
    busy: number;
    unavailable: number;
    disconnected: number;
  };
  recovery: {
    total_retries: number;
    terminal_failures: number;
  };
  performance: {
    avg_execution_ms: number;
  };
}

export interface QueueEntry {
  job_id: string;
  task_id: string;
  task_type: string;
  priority: number;
  attempt_number: number;
  status: string;
  available_at: string;
  created_at: string;
  claimed_by?: string;
}

export interface SystemEvent {
  id: string;
  event_type: string;
  task_id?: string;
  worker_id?: string;
  assignment_id?: string;
  message: string;
  timestamp: string;
  correlation_id?: string;
  metadata?: Record<string, unknown>;
}
