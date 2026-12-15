"""
Data models and schemas for the Failure Recovery Engine (E3).
Follows strict typing using Pydantic v2.
"""

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field, field_validator


class TaskStatus(str, Enum):
    """
    Project-wide standard task status baseline.
    Must adhere strictly to: WAITING, RUNNING, COMPLETED, FAILED.
    """
    WAITING = "WAITING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class RecoveryOutcomeType(str, Enum):
    """Outcome classification of a recovery processing attempt."""
    REQUEUED = "REQUEUED"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    TERMINAL_FAILURE = "TERMINAL_FAILURE"
    ALREADY_COMPLETED = "ALREADY_COMPLETED"
    DUPLICATE_EVENT = "DUPLICATE_EVENT"
    RECOVERY_ERROR = "RECOVERY_ERROR"
    SKIPPED_INELIGIBLE = "SKIPPED_INELIGIBLE"


class FailureDetails(BaseModel):
    """Diagnostic details of a task execution failure."""
    code: str = Field(..., description="Failure category code, e.g., EXECUTION_TIMEOUT, WORKER_CRASH")
    message: str = Field(..., description="Human-readable description of error")
    retryable: Optional[bool] = Field(None, description="Explicit flag indicating if error can be retried")


class TaskAttemptFailedEvent(BaseModel):
    """
    Input Event A: Task Execution Attempt Failed.
    Emitted by E4 or worker execution reporting when an attempt fails.
    """
    event_id: str = Field(..., description="Unique event identifier")
    event_type: Literal["task.attempt_failed"] = "task.attempt_failed"
    occurred_at: datetime = Field(..., description="Event timestamp")
    task_id: str = Field(..., description="Identifier of the task that failed")
    worker_id: Optional[str] = Field(None, description="Worker that was executing the task")
    assignment_id: Optional[str] = Field(None, description="Execution assignment ID")
    attempt_number: int = Field(..., ge=1, description="1-based attempt number that failed")
    failure: FailureDetails = Field(..., description="Failure classification details")
    correlation_id: Optional[str] = Field(None, description="Distributed correlation ID")

    @field_validator("occurred_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v


class WorkerUnavailableEvent(BaseModel):
    """
    Input Event B: Worker Became Unavailable.
    Emitted by E2 (Worker Coordination Engine) upon heartbeat timeout or disconnect.
    """
    event_id: str = Field(..., description="Unique event identifier")
    event_type: Literal["worker.unavailable"] = "worker.unavailable"
    occurred_at: datetime = Field(..., description="Event timestamp")
    worker_id: str = Field(..., description="Identifier of the unavailable worker")
    reason: str = Field("HEARTBEAT_TIMEOUT", description="Reason worker is deemed unavailable")
    last_heartbeat_at: Optional[datetime] = Field(None, description="Timestamp of last received heartbeat")
    correlation_id: Optional[str] = Field(None, description="Distributed correlation ID")

    @field_validator("occurred_at", "last_heartbeat_at")
    @classmethod
    def ensure_utc(cls, v: Optional[datetime]) -> Optional[datetime]:
        if v is not None and v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v


# --- E1 Contract Models ---

class ActiveWorkerTask(BaseModel):
    """Task assigned to an active worker, queried from E1."""
    task_id: str
    worker_id: str
    assignment_id: str
    attempt_number: int = Field(..., ge=1)
    status: str = Field("RUNNING", description="Worker assignment status")
    assigned_at: datetime


class RequeueRequest(BaseModel):
    """
    Output A: Re-queue Request sent to E1 (Job Queue & Dispatch Engine).
    Instructs E1 to return the task to the queue for a future attempt.
    """
    task_id: str
    attempt_number: int = Field(..., ge=1, description="Next attempt number")
    available_at: datetime = Field(..., description="Earliest execution time after backoff")
    reason: str = Field(..., description="Reason for re-queuing")
    idempotency_key: str = Field(..., description="Unique key preventing duplicate downstream insertions")
    correlation_id: Optional[str] = None


class RequeueResponse(BaseModel):
    """Acknowledgement response from E1."""
    success: bool
    task_id: str
    acknowledged_at: datetime
    idempotency_key: str
    error_message: Optional[str] = None


# --- E4 Contract Models ---

class TaskSnapshot(BaseModel):
    """Authoritative snapshot of a task maintained by E4."""
    task_id: str
    status: TaskStatus
    current_attempt: int = 1
    max_attempts: Optional[int] = 3
    result: Optional[Any] = None
    last_error: Optional[str] = None
    updated_at: datetime


class TaskStatusUpdateRequest(BaseModel):
    """
    Output B: Status update command sent to E4 (Result & Status Engine).
    Updates overall task status to WAITING (after requeue) or FAILED (after retry exhaustion).
    """
    task_id: str
    status: TaskStatus
    current_attempt: int
    terminal: bool = False
    recovery_reason: Optional[str] = None
    last_recovery_at: datetime
    failure_details: Optional[Dict[str, Any]] = None


# --- Recovery Engine Internal Models ---

class RecoveryAuditRecord(BaseModel):
    """
    Output C: Durable audit and outcome record produced by E3.
    Preserves full recovery decision history.
    """
    recovery_id: str
    task_id: str
    outcome: RecoveryOutcomeType
    failed_attempt: int
    next_attempt: Optional[int] = None
    reason: str
    recorded_at: datetime
    correlation_id: Optional[str] = None
    idempotency_key: Optional[str] = None
    details: Dict[str, Any] = Field(default_factory=dict)
