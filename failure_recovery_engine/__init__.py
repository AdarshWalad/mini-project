"""
Failure Recovery Engine (E3) Package.
"""

from failure_recovery_engine.clock import Clock, SimulatedClock, SystemClock
from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import (
    DownstreamExecutionError,
    FailureRecoveryEngine,
    MalformedEventError,
)
from failure_recovery_engine.metrics import RecoveryMetrics
from failure_recovery_engine.models import (
    ActiveWorkerTask,
    FailureDetails,
    RecoveryAuditRecord,
    RecoveryOutcomeType,
    RequeueRequest,
    RequeueResponse,
    TaskAttemptFailedEvent,
    TaskSnapshot,
    TaskStatus,
    TaskStatusUpdateRequest,
    WorkerUnavailableEvent,
)
from failure_recovery_engine.policy import BackoffCalculator, FailureClassifier, RetryPolicy
from failure_recovery_engine.store import RecoveryStore

__all__ = [
    "FailureRecoveryEngine",
    "RecoveryConfig",
    "RetryPolicy",
    "BackoffCalculator",
    "FailureClassifier",
    "RecoveryStore",
    "RecoveryMetrics",
    "Clock",
    "SystemClock",
    "SimulatedClock",
    "MalformedEventError",
    "DownstreamExecutionError",
    "TaskStatus",
    "RecoveryOutcomeType",
    "FailureDetails",
    "TaskAttemptFailedEvent",
    "WorkerUnavailableEvent",
    "RequeueRequest",
    "RequeueResponse",
    "TaskSnapshot",
    "TaskStatusUpdateRequest",
    "ActiveWorkerTask",
    "RecoveryAuditRecord",
]
