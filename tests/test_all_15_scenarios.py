"""
Automated Test Suite for Failure Recovery Engine (E3).
Covers all 15 explicit test requirements specified in Section 9 of the prompt:

1. A retryable execution failure results in a re-queue request.
2. A failed attempt increments the attempt number correctly.
3. A task succeeds after being retried.
4. A task is marked FAILED when the total attempt limit is exhausted.
5. A non-retryable error is not retried.
6. A worker-unavailable event identifies multiple affected unfinished tasks.
7. Already-completed tasks are not re-queued.
8. Duplicate events do not create duplicate re-queue operations.
9. Two concurrent recovery events do not schedule the same recovery twice.
10. E1 fails or times out while accepting a re-queue request.
11. E4 fails or times out while processing a status update.
12. An acknowledgement is lost after a queue operation succeeds.
13. Malformed events are handled safely.
14. A process restart does not silently discard a pending recovery.
15. Backoff calculations and maximum delays are correct.
"""

import threading
import uuid
from datetime import datetime, timedelta, timezone
import pytest

from failure_recovery_engine.clock import SimulatedClock
from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import (
    DownstreamExecutionError,
    FailureRecoveryEngine,
    MalformedEventError,
)
from failure_recovery_engine.models import (
    ActiveWorkerTask,
    FailureDetails,
    RecoveryOutcomeType,
    TaskAttemptFailedEvent,
    TaskSnapshot,
    TaskStatus,
    WorkerUnavailableEvent,
)
from failure_recovery_engine.policy import BackoffCalculator
from failure_recovery_engine.store import RecoveryStore
from mocks.mock_queue_engine import MockQueueDispatchEngine
from mocks.mock_status_engine import MockResultStatusEngine
from mocks.mock_worker_coordination import MockWorkerCoordinationEngine


# -----------------------------------------------------------------------------
# 1. A retryable execution failure results in a re-queue request.
# -----------------------------------------------------------------------------
def test_scenario_01_retryable_failure_results_in_requeue(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    Verify that when an execution attempt fails with a retryable error (e.g. EXECUTION_TIMEOUT),
    E3 issues a RequeueRequest to E1 and updates status to WAITING in E4.
    """
    event = TaskAttemptFailedEvent(
        event_id="evt-retry-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-001",
        worker_id="worker-1",
        assignment_id="assign-1",
        attempt_number=1,
        failure=FailureDetails(
            code="EXECUTION_TIMEOUT",
            message="Task exceeded execution deadline",
            retryable=True,
        ),
        correlation_id="corr-001",
    )

    record = engine.handle_task_attempt_failed(event)

    # 1. Outcome must be REQUEUED
    assert record.outcome == RecoveryOutcomeType.REQUEUED
    assert record.task_id == "task-001"
    assert record.next_attempt == 2

    # 2. E1 must have received a requeue request
    requeued = mock_e1.get_requeued_for_task("task-001")
    assert len(requeued) == 1
    assert requeued[0].task_id == "task-001"
    assert requeued[0].attempt_number == 2
    assert requeued[0].reason == "EXECUTION_TIMEOUT"
    assert requeued[0].available_at == base_time + timedelta(seconds=1.0)

    # 3. E4 must have task status set to WAITING
    snapshot = mock_e4.get_task_status("task-001")
    assert snapshot is not None
    assert snapshot.status == TaskStatus.WAITING
    assert snapshot.current_attempt == 2


# -----------------------------------------------------------------------------
# 2. A failed attempt increments the attempt number correctly.
# -----------------------------------------------------------------------------
def test_scenario_02_failed_attempt_increments_attempt_number(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    base_time: datetime,
):
    """
    Verify that attempt numbers are strictly incremented for subsequent attempts.
    Attempt 1 failure -> next attempt is 2.
    Attempt 2 failure -> next attempt is 3.
    """
    # Attempt 1 fails
    ev1 = TaskAttemptFailedEvent(
        event_id="evt-inc-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-inc",
        attempt_number=1,
        failure=FailureDetails(code="NETWORK_ERROR", message="Connection reset"),
    )
    rec1 = engine.handle_task_attempt_failed(ev1)
    assert rec1.failed_attempt == 1
    assert rec1.next_attempt == 2

    # Attempt 2 fails
    ev2 = TaskAttemptFailedEvent(
        event_id="evt-inc-02",
        event_type="task.attempt_failed",
        occurred_at=base_time + timedelta(seconds=5),
        task_id="task-inc",
        attempt_number=2,
        failure=FailureDetails(code="NETWORK_ERROR", message="Connection reset"),
    )
    rec2 = engine.handle_task_attempt_failed(ev2)
    assert rec2.failed_attempt == 2
    assert rec2.next_attempt == 3

    # Total requeues in E1 = 2
    requeued = mock_e1.get_requeued_for_task("task-inc")
    assert len(requeued) == 2
    assert requeued[0].attempt_number == 2
    assert requeued[1].attempt_number == 3


# -----------------------------------------------------------------------------
# 3. A task succeeds after being retried.
# -----------------------------------------------------------------------------
def test_scenario_03_task_succeeds_after_being_retried(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    Verify the complete end-to-end lifecycle:
      Task fails attempt 1 -> E3 recovers and requeues for attempt 2 ->
      Worker executes attempt 2 and marks COMPLETED in E4 ->
      Subsequent checks see the task succeeded.
    """
    # 1. Task fails on attempt 1
    event = TaskAttemptFailedEvent(
        event_id="evt-succ-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-success",
        attempt_number=1,
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Slow node"),
    )
    record = engine.handle_task_attempt_failed(event)
    assert record.outcome == RecoveryOutcomeType.REQUEUED

    # 2. Worker node picks up re-queued task from E1 for attempt 2
    requeued_tasks = mock_e1.get_requeued_for_task("task-success")
    assert len(requeued_tasks) == 1
    requeued_req = requeued_tasks[0]
    assert requeued_req.attempt_number == 2

    # 3. Worker executes attempt 2 successfully and updates E4 to COMPLETED
    mock_e4.register_task(
        TaskSnapshot(
            task_id="task-success",
            status=TaskStatus.COMPLETED,
            current_attempt=2,
            result={"output": 42},
            updated_at=base_time + timedelta(seconds=10),
        )
    )

    # 4. Verify authoritative state in E4
    final_status = mock_e4.get_task_status("task-success")
    assert final_status.status == TaskStatus.COMPLETED
    assert final_status.result == {"output": 42}


# -----------------------------------------------------------------------------
# 4. A task is marked FAILED when the total attempt limit is exhausted.
# -----------------------------------------------------------------------------
def test_scenario_04_task_marked_failed_when_attempts_exhausted(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    With default max_attempts=3, failing attempt 3 must exhaust retries,
    resulting in a TERMINAL_FAILURE outcome and status=FAILED in E4 without requeuing.
    """
    event = TaskAttemptFailedEvent(
        event_id="evt-exhaust-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-exhausted",
        attempt_number=3,  # Already 3rd attempt
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout again"),
    )

    record = engine.handle_task_attempt_failed(event)

    # Outcome must be TERMINAL_FAILURE
    assert record.outcome == RecoveryOutcomeType.TERMINAL_FAILURE
    assert record.next_attempt is None
    assert "MAX_ATTEMPTS_EXCEEDED" in record.reason

    # Must NOT requeue to E1
    assert len(mock_e1.get_requeued_for_task("task-exhausted")) == 0

    # Must update E4 to FAILED (terminal)
    snapshot = mock_e4.get_task_status("task-exhausted")
    assert snapshot is not None
    assert snapshot.status == TaskStatus.FAILED


# -----------------------------------------------------------------------------
# 5. A non-retryable error is not retried.
# -----------------------------------------------------------------------------
def test_scenario_05_non_retryable_error_is_not_retried(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    When an attempt fails due to a non-retryable reason (e.g. INVALID_INPUT or retryable=False),
    E3 must immediately mark the task as terminal failure and NOT requeue.
    """
    event = TaskAttemptFailedEvent(
        event_id="evt-non-retry-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-bad-input",
        attempt_number=1,
        failure=FailureDetails(
            code="INVALID_INPUT",
            message="Payload failed schema validation: negative integer unexpected",
            retryable=False,
        ),
    )

    record = engine.handle_task_attempt_failed(event)

    assert record.outcome == RecoveryOutcomeType.TERMINAL_FAILURE
    assert "NON_RETRYABLE_FAILURE" in record.reason
    assert len(mock_e1.get_requeued_for_task("task-bad-input")) == 0

    snapshot = mock_e4.get_task_status("task-bad-input")
    assert snapshot.status == TaskStatus.FAILED


# -----------------------------------------------------------------------------
# 6. A worker-unavailable event identifies multiple affected unfinished tasks.
# -----------------------------------------------------------------------------
def test_scenario_06_worker_unavailable_identifies_multiple_affected_tasks(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    When E2 notifies that worker-9 crashed, E3 queries E1, discovers all tasks
    assigned to worker-9, and recovers all unfinished tasks.
    """
    worker_id = "worker-9"

    # Worker had 3 tasks active in E1
    mock_e1.assign_task_to_worker(
        worker_id,
        ActiveWorkerTask(
            task_id="t-101",
            worker_id=worker_id,
            assignment_id="a-1",
            attempt_number=1,
            assigned_at=base_time,
        ),
    )
    mock_e1.assign_task_to_worker(
        worker_id,
        ActiveWorkerTask(
            task_id="t-102",
            worker_id=worker_id,
            assignment_id="a-2",
            attempt_number=1,
            assigned_at=base_time,
        ),
    )
    mock_e1.assign_task_to_worker(
        worker_id,
        ActiveWorkerTask(
            task_id="t-103",
            worker_id=worker_id,
            assignment_id="a-3",
            attempt_number=2,
            assigned_at=base_time,
        ),
    )

    event = WorkerUnavailableEvent(
        event_id="evt-worker-crash-01",
        event_type="worker.unavailable",
        occurred_at=base_time,
        worker_id=worker_id,
        reason="HEARTBEAT_TIMEOUT",
    )

    records = engine.handle_worker_unavailable(event)

    # All 3 tasks must be recovered
    assert len(records) == 3
    requeued_task_ids = {r.task_id for r in records if r.outcome == RecoveryOutcomeType.REQUEUED}
    assert requeued_task_ids == {"t-101", "t-102", "t-103"}

    # All 3 must now be in E1 requeued list
    assert len(mock_e1.get_requeued_for_task("t-101")) == 1
    assert len(mock_e1.get_requeued_for_task("t-102")) == 1
    assert len(mock_e1.get_requeued_for_task("t-103")) == 1

    # Attempt numbers incremented
    assert mock_e1.get_requeued_for_task("t-101")[0].attempt_number == 2
    assert mock_e1.get_requeued_for_task("t-102")[0].attempt_number == 2
    assert mock_e1.get_requeued_for_task("t-103")[0].attempt_number == 3


# -----------------------------------------------------------------------------
# 7. Already-completed tasks are not re-queued.
# -----------------------------------------------------------------------------
def test_scenario_07_already_completed_tasks_are_not_requeued(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    If a worker fails but one of its assigned tasks was already recorded COMPLETED in E4,
    E3 must verify status, SKIP the task, and NOT requeue it.
    """
    worker_id = "worker-fast"

    # Task was assigned in E1
    mock_e1.assign_task_to_worker(
        worker_id,
        ActiveWorkerTask(
            task_id="task-already-done",
            worker_id=worker_id,
            assignment_id="a-done",
            attempt_number=1,
            assigned_at=base_time,
        ),
    )

    # But E4 already received completion before the heartbeat timeout event arrived
    mock_e4.register_task(
        TaskSnapshot(
            task_id="task-already-done",
            status=TaskStatus.COMPLETED,
            current_attempt=1,
            result="Success!",
            updated_at=base_time,
        )
    )

    event = WorkerUnavailableEvent(
        event_id="evt-worker-done-01",
        event_type="worker.unavailable",
        occurred_at=base_time + timedelta(seconds=2),
        worker_id=worker_id,
        reason="HEARTBEAT_TIMEOUT",
    )

    records = engine.handle_worker_unavailable(event)

    assert len(records) == 1
    assert records[0].outcome == RecoveryOutcomeType.ALREADY_COMPLETED
    assert len(mock_e1.get_requeued_for_task("task-already-done")) == 0


# -----------------------------------------------------------------------------
# 8. Duplicate events do not create duplicate re-queue operations.
# -----------------------------------------------------------------------------
def test_scenario_08_duplicate_events_do_not_create_duplicate_requeues(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    base_time: datetime,
):
    """
    Sending the exact same event multiple times must not generate multiple requeues.
    The second event must be classified as DUPLICATE_EVENT.
    """
    event = TaskAttemptFailedEvent(
        event_id="evt-dup-check-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-dup",
        attempt_number=1,
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout"),
    )

    rec1 = engine.handle_task_attempt_failed(event)
    assert rec1.outcome == RecoveryOutcomeType.REQUEUED

    rec2 = engine.handle_task_attempt_failed(event)
    assert rec2.outcome == RecoveryOutcomeType.DUPLICATE_EVENT

    # Exactly 1 requeue in E1
    assert len(mock_e1.get_requeued_for_task("task-dup")) == 1


# -----------------------------------------------------------------------------
# 9. Two concurrent recovery events do not schedule the same recovery twice.
# -----------------------------------------------------------------------------
def test_scenario_09_two_concurrent_recovery_events_do_not_schedule_twice(
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    mock_e2: MockWorkerCoordinationEngine,
    recovery_config: RecoveryConfig,
    base_time: datetime,
):
    """
    When two concurrent threads attempt recovery for the same task attempt,
    the durable recovery lock ensures only ONE thread executes the requeue,
    and the other detects the duplicate.
    """
    # Use shared SQLite store
    shared_store = RecoveryStore(":memory:")
    engine = FailureRecoveryEngine(
        queue_engine=mock_e1,
        status_engine=mock_e4,
        worker_engine=mock_e2,
        config=recovery_config,
        store=shared_store,
    )

    results = []
    errors = []

    def run_recovery(event_id: str):
        try:
            ev = TaskAttemptFailedEvent(
                event_id=event_id,
                event_type="task.attempt_failed",
                occurred_at=base_time,
                task_id="task-race-1",
                attempt_number=1,
                failure=FailureDetails(code="WORKER_CRASH", message="Crashed"),
            )
            r = engine.handle_task_attempt_failed(ev)
            results.append(r)
        except Exception as ex:
            errors.append(ex)

    t1 = threading.Thread(target=run_recovery, args=("evt-race-t1",))
    t2 = threading.Thread(target=run_recovery, args=("evt-race-t2",))

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert len(errors) == 0
    assert len(results) == 2

    # Exactly one must be REQUEUED, and the other DUPLICATE_EVENT
    outcomes = [r.outcome for r in results]
    assert RecoveryOutcomeType.REQUEUED in outcomes
    assert RecoveryOutcomeType.DUPLICATE_EVENT in outcomes

    # Requeue in E1 must be exactly 1
    assert len(mock_e1.get_requeued_for_task("task-race-1")) == 1


# -----------------------------------------------------------------------------
# 10. E1 fails or times out while accepting a re-queue request.
# -----------------------------------------------------------------------------
def test_scenario_10_e1_fails_or_times_out_requeue_request(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    base_time: datetime,
):
    """
    If E1 times out or encounters persistent downstream failure,
    E3 attempts bounded retries and logs RECOVERY_ERROR without crashing.
    """
    # Configure mock E1 to fail more times than max_retries
    mock_e1.fail_next_requeues_count = 5

    event = TaskAttemptFailedEvent(
        event_id="evt-e1-timeout",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-e1-fail",
        attempt_number=1,
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout"),
    )

    record = engine.handle_task_attempt_failed(event)

    assert record.outcome == RecoveryOutcomeType.RECOVERY_ERROR
    assert "DOWNSTREAM_ERROR" in record.reason


# -----------------------------------------------------------------------------
# 11. E4 fails or times out while processing a status update.
# -----------------------------------------------------------------------------
def test_scenario_11_e4_fails_or_times_out_status_update(
    engine: FailureRecoveryEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    If E4 times out or fails during status update, E3 attempts bounded retries
    and cleanly handles the downstream failure.
    """
    mock_e4.fail_next_updates_count = 5

    event = TaskAttemptFailedEvent(
        event_id="evt-e4-timeout",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-e4-fail",
        attempt_number=1,
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout"),
    )

    record = engine.handle_task_attempt_failed(event)
    assert record.outcome == RecoveryOutcomeType.RECOVERY_ERROR
    assert "DOWNSTREAM_ERROR" in record.reason


# -----------------------------------------------------------------------------
# 12. An acknowledgement is lost after a queue operation succeeds.
# -----------------------------------------------------------------------------
def test_scenario_12_acknowledgement_lost_after_queue_operation_succeeds(
    engine: FailureRecoveryEngine,
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    base_time: datetime,
):
    """
    Simulate network dropping the ACK on attempt 1 of downstream requeue.
    E3 retries using the SAME idempotency key.
    E1 recognizes the key, returns the cached response, and no duplicate queue item is added!
    """
    # Instruct mock E1 to simulate a lost ACK on the first attempt
    mock_e1.simulate_lost_ack_once = True

    event = TaskAttemptFailedEvent(
        event_id="evt-lost-ack-01",
        event_type="task.attempt_failed",
        occurred_at=base_time,
        task_id="task-lost-ack",
        attempt_number=1,
        failure=FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout"),
    )

    record = engine.handle_task_attempt_failed(event)

    # Recovery succeeded after retry using the idempotency key
    assert record.outcome == RecoveryOutcomeType.REQUEUED

    # E1 queue has exactly 1 entry, not 2
    assert len(mock_e1.get_requeued_for_task("task-lost-ack")) == 1
    assert mock_e4.get_task_status("task-lost-ack").status == TaskStatus.WAITING


# -----------------------------------------------------------------------------
# 13. Malformed events are handled safely.
# -----------------------------------------------------------------------------
def test_scenario_13_malformed_events_handled_safely(
    engine: FailureRecoveryEngine,
):
    """
    Malformed events (missing required fields, negative attempt numbers, wrong types)
    are rejected safely without crashing the engine process.
    """
    # Missing required 'task_id'
    bad_payload = {
        "event_id": "evt-malformed-01",
        "event_type": "task.attempt_failed",
        # task_id omitted
        "attempt_number": 1,
    }

    with pytest.raises(MalformedEventError):
        engine.handle_raw_event(bad_payload)

    # Negative attempt number
    bad_attempt = {
        "event_id": "evt-malformed-02",
        "event_type": "task.attempt_failed",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "task_id": "t-1",
        "attempt_number": -5,
        "failure": {"code": "TIMEOUT", "message": "msg"},
    }

    with pytest.raises(MalformedEventError):
        engine.handle_raw_event(bad_attempt)

    # Engine is completely alive and metrics recorded the malformed events
    assert engine.metrics.malformed_events_count == 2


# -----------------------------------------------------------------------------
# 14. A process restart does not silently discard a pending recovery.
# -----------------------------------------------------------------------------
def test_scenario_14_process_restart_preserves_pending_recovery(
    mock_e1: MockQueueDispatchEngine,
    mock_e4: MockResultStatusEngine,
    recovery_config: RecoveryConfig,
    base_time: datetime,
    tmp_path,
):
    """
    Simulate engine crash while recovery record is in 'PENDING' state in SQLite.
    When a new engine instance starts up with the same database file,
    resume_pending_recoveries() detects and reconciles the pending recovery.
    """
    db_file = str(tmp_path / "recovery_durable.db")

    # Instance 1: Starts recovery and crashes
    store1 = RecoveryStore(db_file)
    store1.acquire_recovery_lock(
        recovery_id="rec-crash-test",
        dedup_key="task-restart:1:CRASH",
        event_id="evt-crash-before-finish",
        task_id="task-restart",
        failed_attempt=1,
        idempotency_key="recover-task-restart-attempt-1",
        reason="WORKER_CRASH",
    )
    # Simulate process abrupt exit (store1 closes without committing)

    # Instance 2: New engine starts up with the same persistent DB
    store2 = RecoveryStore(db_file)
    engine2 = FailureRecoveryEngine(
        queue_engine=mock_e1,
        status_engine=mock_e4,
        config=recovery_config,
        store=store2,
    )

    resumed_count = engine2.resume_pending_recoveries()
    assert resumed_count == 1

    # Verify state is no longer pending
    pending = store2.get_pending_recoveries()
    assert len(pending) == 0

    record = store2.get_recovery_by_id("rec-crash-test")
    assert record is not None
    assert record.outcome == RecoveryOutcomeType.RETRY_SCHEDULED


# -----------------------------------------------------------------------------
# 15. Backoff calculations and maximum delays are correct.
# -----------------------------------------------------------------------------
def test_scenario_15_backoff_calculations_and_max_delays_are_correct():
    """
    Verify exponential backoff calculation:
      Attempt 1 fail: delay = 1.0 * (2^0) = 1.0s
      Attempt 2 fail: delay = 1.0 * (2^1) = 2.0s
      Attempt 3 fail: delay = 1.0 * (2^2) = 4.0s
      Attempt 4 fail: delay = 1.0 * (2^3) = 8.0s
      Attempt 5 fail: delay = 1.0 * (2^4) = 16.0s
      Attempt 6 fail: delay = 1.0 * (2^5) = 32.0s -> CAPPED AT max_backoff = 30.0s!
    """
    cfg = RecoveryConfig(
        initial_backoff_seconds=1.0,
        backoff_multiplier=2.0,
        max_backoff_seconds=30.0,
        enable_jitter=False,
    )

    assert BackoffCalculator.calculate_delay(1, cfg) == 1.0
    assert BackoffCalculator.calculate_delay(2, cfg) == 2.0
    assert BackoffCalculator.calculate_delay(3, cfg) == 4.0
    assert BackoffCalculator.calculate_delay(4, cfg) == 8.0
    assert BackoffCalculator.calculate_delay(5, cfg) == 16.0
    # Attempt 6 yields 32s, but must be capped at 30.0s max delay
    assert BackoffCalculator.calculate_delay(6, cfg) == 30.0
    assert BackoffCalculator.calculate_delay(10, cfg) == 30.0
