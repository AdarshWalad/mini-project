"""
Pytest fixtures and test configuration for Failure Recovery Engine test suite.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path
import pytest

# Ensure distributed_job_queue root is on sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from failure_recovery_engine.clock import SimulatedClock
from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import FailureRecoveryEngine
from failure_recovery_engine.metrics import RecoveryMetrics
from failure_recovery_engine.store import RecoveryStore
from mocks.mock_queue_engine import MockQueueDispatchEngine
from mocks.mock_status_engine import MockResultStatusEngine
from mocks.mock_worker_coordination import MockWorkerCoordinationEngine


@pytest.fixture
def base_time() -> datetime:
    return datetime(2026, 10, 23, 16, 0, 0, tzinfo=timezone.utc)


@pytest.fixture
def simulated_clock(base_time: datetime) -> SimulatedClock:
    return SimulatedClock(initial_time=base_time)


@pytest.fixture
def mock_e1() -> MockQueueDispatchEngine:
    return MockQueueDispatchEngine()


@pytest.fixture
def mock_e4() -> MockResultStatusEngine:
    return MockResultStatusEngine()


@pytest.fixture
def mock_e2() -> MockWorkerCoordinationEngine:
    return MockWorkerCoordinationEngine()


@pytest.fixture
def recovery_config() -> RecoveryConfig:
    return RecoveryConfig(
        max_attempts=3,
        initial_backoff_seconds=1.0,
        backoff_multiplier=2.0,
        max_backoff_seconds=30.0,
        enable_jitter=False,
        downstream_max_retries=3,
        downstream_retry_delay_seconds=0.01,
        sqlite_db_path=":memory:",
    )


@pytest.fixture
def recovery_store() -> RecoveryStore:
    return RecoveryStore(":memory:")


@pytest.fixture
def recovery_metrics() -> RecoveryMetrics:
    return RecoveryMetrics()


@pytest.fixture
def engine(
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    mock_e2: MockWorkerCoordinationEngine,
    recovery_config: RecoveryConfig,
    simulated_clock: SimulatedClock,
    recovery_store: RecoveryStore,
    recovery_metrics: RecoveryMetrics,
) -> FailureRecoveryEngine:
    return FailureRecoveryEngine(
        queue_engine=mock_e1,
        status_engine=mock_e4,
        worker_engine=mock_e2,
        config=recovery_config,
        clock=simulated_clock,
        store=recovery_store,
        metrics=recovery_metrics,
    )
