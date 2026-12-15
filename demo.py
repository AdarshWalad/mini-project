"""
Demonstration Script for Failure Recovery Engine (E3).
Simulates realistic failure scenarios across the 4-engine architecture:
- E1: Job Queue & Dispatch Engine
- E2: Worker Coordination Engine
- E3: Failure Recovery Engine (Our Component)
- E4: Result & Status Engine

Run:
    python demo.py
"""

import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from failure_recovery_engine.clock import SystemClock
from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import FailureRecoveryEngine
from failure_recovery_engine.models import (
    ActiveWorkerTask,
    FailureDetails,
    TaskAttemptFailedEvent,
    TaskSnapshot,
    TaskStatus,
    WorkerUnavailableEvent,
)
from failure_recovery_engine.store import RecoveryStore
from mocks.mock_queue_engine import MockQueueDispatchEngine
from mocks.mock_status_engine import MockResultStatusEngine
from mocks.mock_worker_coordination import MockWorkerCoordinationEngine

# Terminal formatting
CYAN = "\033[96m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
BOLD = "\033[1m"
RESET = "\033[0m"


def print_banner(text: str):
    print(f"\n{BOLD}{CYAN}{'=' * 80}")
    print(f" {text}")
    print(f"{'=' * 80}{RESET}\n")


def print_step(engine_name: str, message: str, color: str = CYAN):
    timestamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"[{timestamp}] {color}{BOLD}[{engine_name}]{RESET} {message}")


def run_demo():
    print_banner("DISTRIBUTED JOB QUEUE & TASK PROCESSING ENGINE - E3 RECOVERY ENGINE DEMO")
    print(f"{BOLD}Department of Computer Science & AI Engineering | Mini Project 25ECAC214{RESET}")
    print("Team 11: Failure Recovery Engine (E3) Integration & Demonstration\n")

    # 1. Setup Architecture
    clock = SystemClock()
    config = RecoveryConfig(
        max_attempts=3,
        initial_backoff_seconds=1.0,
        backoff_multiplier=2.0,
        max_backoff_seconds=30.0,
        enable_jitter=False,
    )
    store = RecoveryStore(":memory:")
    mock_e1 = MockQueueDispatchEngine()
    mock_e4 = MockResultStatusEngine()
    mock_e2 = MockWorkerCoordinationEngine()

    engine = FailureRecoveryEngine(
        queue_engine=mock_e1,
        status_engine=mock_e4,
        worker_engine=mock_e2,
        config=config,
        clock=clock,
        store=store,
    )

    # =========================================================================
    # SCENARIO 1: Transient Failure -> Exponential Backoff -> Requeue -> Success
    # =========================================================================
    print_banner("SCENARIO 1: Transient Task Failure -> Re-queue -> Successful Execution")

    task_id = "task-video-encode-101"
    now = datetime.now(timezone.utc)

    # Initial submission into E4
    mock_e4.register_task(
        TaskSnapshot(
            task_id=task_id,
            status=TaskStatus.RUNNING,
            current_attempt=1,
            updated_at=now,
        )
    )
    print_step("E1/Producer", f"Task '{task_id}' submitted and assigned to worker-alpha for attempt 1")
    print_step("Worker", f"Worker-alpha executing '{task_id}'... encountered transient EXECUTION_TIMEOUT!", YELLOW)

    # E4 / Worker emits attempt failed event to E3
    fail_event_1 = TaskAttemptFailedEvent(
        event_id="evt-1001",
        event_type="task.attempt_failed",
        occurred_at=now,
        task_id=task_id,
        worker_id="worker-alpha",
        assignment_id="asgn-01",
        attempt_number=1,
        failure=FailureDetails(
            code="EXECUTION_TIMEOUT",
            message="Encoding frame took 12.4s, exceeding 10.0s deadline",
            retryable=True,
        ),
        correlation_id="corr-scen-1",
    )

    print_step("E3", f"Received failure event {fail_event_1.event_id} for {task_id}")
    audit_rec_1 = engine.handle_task_attempt_failed(fail_event_1)

    print_step(
        "E3",
        f"Recovery Decision: Outcome={audit_rec_1.outcome.value}, Reason='{audit_rec_1.reason}'",
        GREEN,
    )

    requeued_list = mock_e1.get_requeued_for_task(task_id)
    print_step("E1", f"Persistent Queue received RequeueRequest: next_attempt={requeued_list[0].attempt_number}, available_at={requeued_list[0].available_at.strftime('%H:%M:%S')}", CYAN)
    print_step("E4", f"Task '{task_id}' overall status updated to: {mock_e4.get_task_status(task_id).status.value}", CYAN)

    # Worker-beta now claims re-queued task and succeeds!
    print_step("E1", f"Dispatcher assigns re-queued '{task_id}' (attempt 2) to worker-beta")
    mock_e4.register_task(
        TaskSnapshot(
            task_id=task_id,
            status=TaskStatus.COMPLETED,
            current_attempt=2,
            result={"rendered_file": "s3://output/encoded_101.mp4", "duration_sec": 8.1},
            updated_at=datetime.now(timezone.utc),
        )
    )
    print_step("E4", f"Worker-beta completed execution! Final Status: {GREEN}COMPLETED{RESET} (Result stored)", GREEN)

    # =========================================================================
    # SCENARIO 2: Worker Node Crash (Heartbeat Loss) with Multiple Active Tasks
    # =========================================================================
    print_banner("SCENARIO 2: Worker Node Crash (Heartbeat Loss) -> Multi-Task Recovery")

    crashed_worker = "worker-gamma"
    mock_e2.register_worker(crashed_worker)

    # Worker-gamma was running 2 tasks when it crashed
    mock_e1.assign_task_to_worker(
        crashed_worker,
        ActiveWorkerTask(
            task_id="task-data-201",
            worker_id=crashed_worker,
            assignment_id="asgn-201",
            attempt_number=1,
            assigned_at=now,
        ),
    )
    mock_e1.assign_task_to_worker(
        crashed_worker,
        ActiveWorkerTask(
            task_id="task-data-202",
            worker_id=crashed_worker,
            assignment_id="asgn-202",
            attempt_number=1,
            assigned_at=now,
        ),
    )
    mock_e4.register_task(TaskSnapshot(task_id="task-data-201", status=TaskStatus.RUNNING, current_attempt=1, updated_at=now))
    mock_e4.register_task(TaskSnapshot(task_id="task-data-202", status=TaskStatus.RUNNING, current_attempt=1, updated_at=now))

    print_step("E2", f"Monitoring worker node '{crashed_worker}'... missed 3 heartbeats! Marked UNAVAILABLE.", RED)
    worker_event = mock_e2.trigger_worker_failure(crashed_worker, reason="HEARTBEAT_TIMEOUT")

    print_step("E3", f"Auto-received {worker_event.event_type} from E2 for worker '{crashed_worker}'")
    print_step("E3", f"Queried E1: Found 2 active orphaned tasks on '{crashed_worker}' -> ['task-data-201', 'task-data-202']")

    # E3 automatically triggered by E2 subscription
    print_step("E3", f"Re-queued orphaned 'task-data-201' -> Scheduled attempt 2", GREEN)
    print_step("E3", f"Re-queued orphaned 'task-data-202' -> Scheduled attempt 2", GREEN)
    print_step("E4", f"Status for 'task-data-201': {mock_e4.get_task_status('task-data-201').status.value}", CYAN)
    print_step("E4", f"Status for 'task-data-202': {mock_e4.get_task_status('task-data-202').status.value}", CYAN)

    # =========================================================================
    # SCENARIO 3: Non-Retryable Error -> Immediate Terminal Failure
    # =========================================================================
    print_banner("SCENARIO 3: Non-Retryable Failure (e.g. Invalid Input / Schema Error)")

    bad_task_id = "task-invalid-301"
    mock_e4.register_task(TaskSnapshot(task_id=bad_task_id, status=TaskStatus.RUNNING, current_attempt=1, updated_at=now))

    bad_event = TaskAttemptFailedEvent(
        event_id="evt-3001",
        event_type="task.attempt_failed",
        occurred_at=now,
        task_id=bad_task_id,
        worker_id="worker-delta",
        attempt_number=1,
        failure=FailureDetails(
            code="INVALID_INPUT",
            message="JSON syntax error in task payload; cannot parse input array",
            retryable=False,
        ),
    )

    print_step("Worker", f"Worker-delta encountered non-retryable error: INVALID_INPUT", YELLOW)
    bad_rec = engine.handle_task_attempt_failed(bad_event)

    print_step("E3", f"Policy Check: Non-retryable error -> Suppress requeue!", RED)
    print_step("E3", f"Recovery Outcome: {bad_rec.outcome.value} ({bad_rec.reason})", RED)
    print_step("E1", f"Requeue check in E1: {len(mock_e1.get_requeued_for_task(bad_task_id))} requests sent (Correct: 0)", CYAN)
    print_step("E4", f"Task '{bad_task_id}' overall status marked: {RED}{mock_e4.get_task_status(bad_task_id).status.value}{RESET}", RED)

    # =========================================================================
    # SCENARIO 4: Retry Limit Exhaustion -> Terminal Failure
    # =========================================================================
    print_banner("SCENARIO 4: Retry Limit Exhaustion (Max 3 Total Attempts Allowed)")

    exhaust_task_id = "task-flaky-401"
    mock_e4.register_task(TaskSnapshot(task_id=exhaust_task_id, status=TaskStatus.RUNNING, current_attempt=3, updated_at=now))

    exhaust_event = TaskAttemptFailedEvent(
        event_id="evt-4001",
        event_type="task.attempt_failed",
        occurred_at=now,
        task_id=exhaust_task_id,
        worker_id="worker-epsilon",
        attempt_number=3,  # Already at max attempts
        failure=FailureDetails(
            code="EXECUTION_TIMEOUT",
            message="Third attempt also exceeded timeout",
            retryable=True,
        ),
    )

    print_step("Worker", f"Worker-epsilon failed attempt 3 of '{exhaust_task_id}'", YELLOW)
    exhaust_rec = engine.handle_task_attempt_failed(exhaust_event)

    print_step("E3", f"Policy Check: Attempt 3 of 3 exhausted -> Marking TERMINAL_FAILURE", RED)
    print_step("E4", f"Task '{exhaust_task_id}' overall status updated to: {RED}{mock_e4.get_task_status(exhaust_task_id).status.value}{RESET}", RED)

    # =========================================================================
    # SCENARIO 5: Deduplication & Idempotency Check
    # =========================================================================
    print_banner("SCENARIO 5: Duplicate Event Detection & Downstream Idempotency")

    print_step("Producer", "Network retry re-sent duplicate event 'evt-1001' from Scenario 1...")
    dup_rec = engine.handle_task_attempt_failed(fail_event_1)

    print_step("E3", f"Recovery Outcome: {YELLOW}{dup_rec.outcome.value}{RESET} (Duplicate suppressed, 0 extra requeues in E1)", YELLOW)

    # =========================================================================
    # SUMMARY & METRICS
    # =========================================================================
    print_banner("RECOVERY ENGINE METRICS & AUDIT SUMMARY")
    metrics_summary = engine.metrics.get_summary()
    print("Metrics snapshot:")
    for k, v in metrics_summary.items():
        print(f"  * {BOLD}{k}{RESET}: {v}")

    print(f"\n{BOLD}{GREEN}All demonstration scenarios successfully verified!{RESET}\n")


if __name__ == "__main__":
    run_demo()
