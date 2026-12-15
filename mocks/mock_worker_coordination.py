"""
Mock implementation of Engine 2: Worker Coordination Engine (E2).
Simulates worker registration, heartbeat tracking, and notification of worker failure events to E3.
"""

from datetime import datetime, timezone
from typing import Callable, List, Set
from failure_recovery_engine.models import WorkerUnavailableEvent
from interfaces.worker_coordination import IWorkerCoordinationEngine


class MockWorkerCoordinationEngine(IWorkerCoordinationEngine):
    """In-memory mock for E2 Worker Coordination Engine."""

    def __init__(self):
        self.registered_workers: Set[str] = set()
        self.subscribers: List[Callable[[WorkerUnavailableEvent], None]] = []
        self.emitted_events: List[WorkerUnavailableEvent] = []

    def register_worker(self, worker_id: str) -> None:
        """Register a worker in E2."""
        self.registered_workers.add(worker_id)

    def unregister_worker(self, worker_id: str) -> None:
        """Unregister a worker in E2."""
        self.registered_workers.discard(worker_id)

    def subscribe_worker_unavailable(self, handler: Callable[[WorkerUnavailableEvent], None]) -> None:
        """Register a callback for worker unavailable events."""
        self.subscribers.append(handler)

    def get_registered_workers(self) -> List[str]:
        return list(self.registered_workers)

    def trigger_worker_failure(
        self,
        worker_id: str,
        reason: str = "HEARTBEAT_TIMEOUT",
        correlation_id: str = "corr-test",
    ) -> WorkerUnavailableEvent:
        """
        Simulates worker failure detection in E2.
        Constructs a WorkerUnavailableEvent and dispatches to registered subscribers (E3).
        """
        now = datetime.now(timezone.utc)
        self.unregister_worker(worker_id)
        event = WorkerUnavailableEvent(
            event_id=f"evt-worker-{worker_id}-{int(now.timestamp())}",
            event_type="worker.unavailable",
            occurred_at=now,
            worker_id=worker_id,
            reason=reason,
            last_heartbeat_at=now,
            correlation_id=correlation_id,
        )
        self.emitted_events.append(event)
        for sub in self.subscribers:
            sub(event)
        return event
