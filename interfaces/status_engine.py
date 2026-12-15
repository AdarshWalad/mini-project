"""
Contract and interface for Engine 4: Result & Status Engine (E4).
E4 maintains authoritative task status, execution history, results, and outcomes.
"""

from abc import ABC, abstractmethod
from typing import Optional
from failure_recovery_engine.models import FailureDetails, TaskSnapshot, TaskStatusUpdateRequest


class IResultStatusEngine(ABC):
    """
    Interface representing Engine 4 (Result & Status Engine).
    E4 is the single source of truth for task status (WAITING, RUNNING, COMPLETED, FAILED).
    """

    @abstractmethod
    def get_task_status(self, task_id: str) -> Optional[TaskSnapshot]:
        """Fetch the authoritative status and snapshot of a task."""
        pass

    @abstractmethod
    def record_failure_attempt(
        self,
        task_id: str,
        attempt_number: int,
        failure: FailureDetails,
    ) -> bool:
        """
        Record an interrupted execution or failure attempt in the task's execution history.
        E3 calls this if E4 has not already logged the attempt failure.
        """
        pass

    @abstractmethod
    def update_task_status(self, update: TaskStatusUpdateRequest) -> bool:
        """
        Update the overall task status (e.g. to WAITING after re-queue, or FAILED if terminal).
        """
        pass
