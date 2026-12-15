"""
Clock abstraction for Failure Recovery Engine.
Provides injectable time sources for deterministic, fast unit testing without real delays.
"""

from abc import ABC, abstractmethod
from datetime import datetime, timezone, timedelta
from typing import Optional


class Clock(ABC):
    """Abstract base clock interface."""

    @abstractmethod
    def now(self) -> datetime:
        """Return the current datetime in UTC."""
        pass

    @abstractmethod
    def sleep(self, seconds: float) -> None:
        """Pause or advance clock by given seconds."""
        pass


class SystemClock(Clock):
    """Wall-clock implementation using system time in UTC."""

    def now(self) -> datetime:
        return datetime.now(timezone.utc)

    def sleep(self, seconds: float) -> None:
        import time
        if seconds > 0:
            time.sleep(seconds)


class SimulatedClock(Clock):
    """
    Simulated clock for fast, deterministic testing.
    Allows advancing time instantly without blocking the test thread.
    """

    def __init__(self, initial_time: Optional[datetime] = None):
        if initial_time is None:
            self._current_time = datetime(2026, 10, 23, 16, 0, 0, tzinfo=timezone.utc)
        else:
            if initial_time.tzinfo is None:
                self._current_time = initial_time.replace(tzinfo=timezone.utc)
            else:
                self._current_time = initial_time

    def now(self) -> datetime:
        return self._current_time

    def set_time(self, new_time: datetime) -> None:
        if new_time.tzinfo is None:
            self._current_time = new_time.replace(tzinfo=timezone.utc)
        else:
            self._current_time = new_time

    def advance(self, seconds: float) -> datetime:
        self._current_time += timedelta(seconds=seconds)
        return self._current_time

    def sleep(self, seconds: float) -> None:
        """Simulate sleep by advancing simulated time instantly."""
        self.advance(seconds)
