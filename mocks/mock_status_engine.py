"""
Mock implementation of Engine 4: Result & Status Engine (E4).
Maintains authoritative task status, attempt history, and results in memory with fault injection.
"""

from datetime import datetime, timezone
from typing import Dict, List, Optional
from failure_recovery_engine.models import (
    FailureDetails,
    TaskSnapshot,
    TaskStatus,
    TaskStatusUpdateRequest,
)
from interfaces.status_engine import IResultStatusEngine
from mocks.mock_queue_engine import DownstreamEngineError, DownstreamTimeoutError


class MockResultStatusEngine(IResultStatusEngine):
    """In-memory mock for E4 Result & Status Engine."""

    def __init__(self):
        # Maps task_id -> TaskSnapshot
        self.tasks: Dict[str, TaskSnapshot] = {}
        # Maps task_id -> list of recorded failure attempts
        self.failure_history: Dict[str, List[Dict[str, str]]] = {}
        # List of all received status updates
        self.received_updates: List[TaskStatusUpdateRequest] = []

        # Fault injection controls
        self.fail_next_updates_count: int = 0
        self.simulate_timeout: bool = False

    def register_task(self, snapshot: TaskSnapshot) -> None:
        """Helper to pre-populate tasks in test scenarios."""
        self.tasks[snapshot.task_id] = snapshot

    def get_task_status(self, task_id: str) -> Optional[TaskSnapshot]:
        """Fetch current task status from authoritative store."""
        return self.tasks.get(task_id)

    def record_failure_attempt(
        self,
        task_id: str,
        attempt_number: int,
        failure: FailureDetails,
    ) -> bool:
        """Logs an attempt failure in task attempt history."""
        if task_id not in self.failure_history:
            self.failure_history[task_id] = []
        self.failure_history[task_id].append({
            "attempt": attempt_number,
            "code": failure.code,
            "message": failure.message,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })
        return True

    def update_task_status(self, update: TaskStatusUpdateRequest) -> bool:
        """Updates overall task status."""
        # 1. Fault injection: Timeout
        if self.simulate_timeout:
            self.simulate_timeout = False
            raise DownstreamTimeoutError(f"E4 timed out while updating status for task {update.task_id}")

        # 2. Fault injection: Transient error
        if self.fail_next_updates_count > 0:
            self.fail_next_updates_count -= 1
            raise DownstreamEngineError(f"E4 database locked or unavailable for task {update.task_id}")

        self.received_updates.append(update)

        current = self.tasks.get(update.task_id)
        if current:
            current.status = update.status
            current.current_attempt = update.current_attempt
            current.last_error = update.recovery_reason
            current.updated_at = update.last_recovery_at
        else:
            self.tasks[update.task_id] = TaskSnapshot(
                task_id=update.task_id,
                status=update.status,
                current_attempt=update.current_attempt,
                last_error=update.recovery_reason,
                updated_at=update.last_recovery_at,
            )
        return True

    def get_task_updates(self, task_id: str) -> List[TaskStatusUpdateRequest]:
        """Test helper to retrieve all updates applied to a task."""
        return [u for u in self.received_updates if u.task_id == task_id]
