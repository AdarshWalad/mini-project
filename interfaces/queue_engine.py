"""
Contract and interface for Engine 1: Job Queue & Dispatch Engine (E1).
Defines the required methods that E3 calls to discover active tasks and submit re-queue requests.
"""

from abc import ABC, abstractmethod
from typing import List
from failure_recovery_engine.models import ActiveWorkerTask, RequeueRequest, RequeueResponse


class IQueueDispatchEngine(ABC):
    """
    Interface representing Engine 1 (Job Queue & Dispatch Engine).
    E1 owns the persistent queue, worker task assignment, and re-queuing.
    """

    @abstractmethod
    def get_active_tasks_for_worker(self, worker_id: str) -> List[ActiveWorkerTask]:
        """
        Retrieves all currently active or assigned tasks for a given worker.
        E3 calls this when E2 notifies that a worker has become unavailable.
        """
        pass

    @abstractmethod
    def requeue_task(self, request: RequeueRequest) -> RequeueResponse:
        """
        Requests E1 to place an interrupted task back onto the persistent queue.
        Must be idempotent with respect to request.idempotency_key.
        """
        pass
