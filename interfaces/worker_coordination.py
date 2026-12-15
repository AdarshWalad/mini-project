"""
Contract and interface for Engine 2: Worker Coordination Engine (E2).
E2 owns worker registration, heartbeats, and liveness monitoring.
When a worker becomes unavailable, E2 emits worker.unavailable events to E3.
"""

from abc import ABC, abstractmethod
from typing import Callable, List
from failure_recovery_engine.models import WorkerUnavailableEvent


class IWorkerCoordinationEngine(ABC):
    """
    Interface representing Engine 2 (Worker Coordination Engine).
    E3 does not implement heartbeats or worker tracking; it subscribes to E2's failure events.
    """

    @abstractmethod
    def subscribe_worker_unavailable(self, handler: Callable[[WorkerUnavailableEvent], None]) -> None:
        """Register a handler (such as E3) to receive worker unavailable notifications."""
        pass

    @abstractmethod
    def get_registered_workers(self) -> List[str]:
        """Query currently registered worker IDs (optional diagnostic)."""
        pass
