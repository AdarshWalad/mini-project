"""
Mock implementation of Engine 1: Job Queue & Dispatch Engine (E1).
Provides full in-memory queue simulation with fault injection capabilities for testing.
"""

from datetime import datetime, timezone
from typing import Dict, List, Optional
from failure_recovery_engine.models import ActiveWorkerTask, RequeueRequest, RequeueResponse
from interfaces.queue_engine import IQueueDispatchEngine


class DownstreamEngineError(Exception):
    """Raised when downstream engine simulates a network failure or error."""
    pass


class DownstreamTimeoutError(DownstreamEngineError):
    """Raised when downstream engine simulates a timeout."""
    pass


class MockQueueDispatchEngine(IQueueDispatchEngine):
    """In-memory mock for E1 Job Queue & Dispatch Engine."""

    def __init__(self):
        # Maps worker_id -> list of ActiveWorkerTask
        self.worker_active_tasks: Dict[str, List[ActiveWorkerTask]] = {}
        # List of received requeue requests
        self.requeued_tasks: List[RequeueRequest] = []
        # Idempotency cache: idempotency_key -> RequeueResponse
        self.idempotency_records: Dict[str, RequeueResponse] = {}

        # Fault injection controls
        self.fail_next_requeues_count: int = 0
        self.simulate_timeout: bool = False
        self.simulate_lost_ack_once: bool = False

    def assign_task_to_worker(self, worker_id: str, task: ActiveWorkerTask) -> None:
        """Helper for test setups to populate active tasks for a worker."""
        if worker_id not in self.worker_active_tasks:
            self.worker_active_tasks[worker_id] = []
        self.worker_active_tasks[worker_id].append(task)

    def remove_active_task(self, worker_id: str, task_id: str) -> None:
        """Remove a task from worker's active list."""
        if worker_id in self.worker_active_tasks:
            self.worker_active_tasks[worker_id] = [
                t for t in self.worker_active_tasks[worker_id] if t.task_id != task_id
            ]

    def get_active_tasks_for_worker(self, worker_id: str) -> List[ActiveWorkerTask]:
        """Returns the list of active tasks for worker."""
        return list(self.worker_active_tasks.get(worker_id, []))

    def requeue_task(self, request: RequeueRequest) -> RequeueResponse:
        """
        Processes a requeue request.
        Simulates idempotency, transient failure injection, timeouts, and lost ACKs.
        """
        # 1. Fault injection: Timeout
        if self.simulate_timeout:
            self.simulate_timeout = False
            raise DownstreamTimeoutError(f"E1 timed out while requeuing task {request.task_id}")

        # 2. Fault injection: Transient error
        if self.fail_next_requeues_count > 0:
            self.fail_next_requeues_count -= 1
            raise DownstreamEngineError(f"E1 internal database unavailable during requeue for {request.task_id}")

        # 3. Check idempotency cache: if already processed with this key, return cached response
        if request.idempotency_key in self.idempotency_records:
            return self.idempotency_records[request.idempotency_key]

        # 4. Fault injection: Lost ACK simulation
        # The queue accepts the task, but the network drops the acknowledgement on the first attempt
        if self.simulate_lost_ack_once:
            self.simulate_lost_ack_once = False
            self.requeued_tasks.append(request)
            # Record cached response in E1 internally
            now = datetime.now(timezone.utc)
            self.idempotency_records[request.idempotency_key] = RequeueResponse(
                success=True,
                task_id=request.task_id,
                acknowledged_at=now,
                idempotency_key=request.idempotency_key,
            )
            # Raise exception simulating connection drop before client got ACK
            raise DownstreamEngineError("Network connection dropped before ACK could be delivered")

        # 5. Normal successful processing
        now = datetime.now(timezone.utc)
        self.requeued_tasks.append(request)
        response = RequeueResponse(
            success=True,
            task_id=request.task_id,
            acknowledged_at=now,
            idempotency_key=request.idempotency_key,
        )
        self.idempotency_records[request.idempotency_key] = response
        return response

    def get_requeued_for_task(self, task_id: str) -> List[RequeueRequest]:
        """Test helper to verify requeue history for a task."""
        return [r for r in self.requeued_tasks if r.task_id == task_id]
