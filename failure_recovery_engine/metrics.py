"""
Metrics collector for Failure Recovery Engine (E3).
Tracks counts, outcomes, latency, and error rates for observability.
"""

import threading
from typing import Any, Dict


class RecoveryMetrics:
    """Thread-safe in-memory metrics registry for recovery operations."""

    def __init__(self):
        self._lock = threading.Lock()
        self.events_received: Dict[str, int] = {}
        self.recovery_outcomes: Dict[str, int] = {}
        self.downstream_calls: Dict[str, int] = {
            "e1_requeue_success": 0,
            "e1_requeue_failure": 0,
            "e4_status_update_success": 0,
            "e4_status_update_failure": 0,
            "downstream_retries": 0,
        }
        self.malformed_events_count: int = 0

    def record_event_received(self, event_type: str) -> None:
        with self._lock:
            self.events_received[event_type] = self.events_received.get(event_type, 0) + 1

    def record_malformed_event(self) -> None:
        with self._lock:
            self.malformed_events_count += 1

    def record_outcome(self, outcome: str) -> None:
        with self._lock:
            self.recovery_outcomes[outcome] = self.recovery_outcomes.get(outcome, 0) + 1

    def record_downstream_call(self, call_name: str, success: bool) -> None:
        with self._lock:
            key = f"{call_name}_{'success' if success else 'failure'}"
            self.downstream_calls[key] = self.downstream_calls.get(key, 0) + 1

    def record_downstream_retry(self) -> None:
        with self._lock:
            self.downstream_calls["downstream_retries"] += 1

    def get_summary(self) -> Dict[str, Any]:
        """Return a structured dictionary snapshot of current metrics."""
        with self._lock:
            return {
                "events_received": dict(self.events_received),
                "recovery_outcomes": dict(self.recovery_outcomes),
                "downstream_calls": dict(self.downstream_calls),
                "malformed_events_total": self.malformed_events_count,
            }

    def reset(self) -> None:
        """Reset all metrics (primarily used in testing)."""
        with self._lock:
            self.events_received.clear()
            self.recovery_outcomes.clear()
            self.downstream_calls = {
                "e1_requeue_success": 0,
                "e1_requeue_failure": 0,
                "e4_status_update_success": 0,
                "e4_status_update_failure": 0,
                "downstream_retries": 0,
            }
            self.malformed_events_count = 0
