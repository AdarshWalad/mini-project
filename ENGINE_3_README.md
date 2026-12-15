# Engine 3 (E3): Failure Recovery Engine

**Project:** Distributed Job Queue & Task Processing Engine  
**Course:** Mini Project (25ECAC214) – V Semester, 2025–26  
**Institution:** KLE Technological University – Department of Computer Science & Artificial Intelligence Engineering  
**Guide:** Ms. Pooja Shettar  
**Team 11:**
- **Adarsh W (USN: 01fe24bci071)** — *Engine 3: Failure Recovery Engine (Owner)*
- Mansi D (USN: 01fe24bci115) — *Engine 1: Job Queue & Dispatch Engine*
- Shravya A (USN: 01fe24bci001) — *Engine 2: Worker Coordination Engine*
- Tanmayee K (USN: 01fe24bci007) — *Engine 4: Result & Status Engine*

---

## 1. Executive Summary & Objective

In a distributed job processing architecture, tasks can be interrupted by execution timeouts, unexpected worker crashes, or transient network partitions. Without an automated recovery coordinator, interrupted tasks become silently orphaned or permanently lost.

**Engine 3 (Failure Recovery Engine)** is the fault-tolerance hub of the system. Its role is strictly focused on:
1. Receiving task execution failures and worker unavailability notifications.
2. Interrogating E1 and E4 to identify affected, unfinished tasks.
3. Applying configurable retry policies and exponential backoff calculations.
4. Coordinating re-queuing through E1 without manipulating internal queue tables directly.
5. Updating overall task status to `WAITING` (or `FAILED` if retries are exhausted) in E4.
6. Preventing duplicate recovery actions, race conditions, and thundering-herd problems using durable deduplication keys and downstream idempotency tokens.

---

## 2. Four-Engine Architectural Boundaries

| Engine | Ownership & Scope | E3 Integration Boundary |
| :--- | :--- | :--- |
| **E1: Job Queue & Dispatch** | Persistent queue storage, task assignment to workers, physical re-queuing, worker selection. | E3 calls `getActiveTasksForWorker(workerId)` and `requeueTask(...)`. E3 **never** inserts directly into queue tables or chooses which worker runs next. |
| **E2: Worker Coordination** | Worker registration, heartbeat monitoring, and liveness detection. | E2 emits `worker.unavailable` events to E3. E3 **never** implements a second heartbeat system. |
| **E3: Failure Recovery (OUR ENGINE)** | Recovery decisions, retry eligibility, backoff delays, deduplication, durable audit logs. | Coordinates recovery between E1, E2, and E4. |
| **E4: Result & Status** | Authoritative task status (`WAITING`, `RUNNING`, `COMPLETED`, `FAILED`), execution attempt history, final results. | E3 queries task status from E4, logs interrupted attempts, and updates overall status to `WAITING` or `FAILED`. E3 **never** maintains a competing task results database. |

---

## 3. Core Recovery Flow

```mermaid
flowchart TD
    A["Failure Event Occurs<br/>(Task Attempt Failed or Worker Unavailable)"] --> B["Step 1: Validate Schema & Event ID"]
    B --> C["Step 2: Durable Deduplication Check (SQLite)"]
    C -->|Duplicate Event| D["Log DUPLICATE_EVENT & Skip"]
    C -->|New Event| E["Step 3: Query E4 for Latest Authoritative Status"]
    E -->|Status == COMPLETED| F["Task Already Succeeded -> Log ALREADY_COMPLETED & Skip"]
    E -->|Status == RUNNING or Interrupted| G["Step 4: Evaluate Retry Policy"]
    G --> H{"Is Failure Retryable?<br/>(e.g., Timeout, Crash vs Invalid Input)"}
    H -->|No| I["Mark Terminal Failure in E4 (status=FAILED)"]
    H -->|Yes| J{"Attempt Count < Max Allowed?<br/>(Default: 3 total attempts)"}
    J -->|Limit Exhausted| I
    J -->|Eligible| K["Step 5: Calculate Exponential Backoff Delay<br/>delay = initial * (multiplier ^ attempt-1)"]
    K --> L["Step 6: Request Re-queue from E1<br/>(Includes idempotency_key)"]
    L --> M["Step 7: Update Status in E4<br/>(status=WAITING, attempt=next)"]
    M --> N["Step 8: Commit Durable Audit Record (SQLite)"]
```

---

## 4. Input Event Schemas

E3 accepts two primary typed event contracts:

### Input A: `task.attempt_failed`
Emitted by workers or E4 when a single execution attempt fails.

```json
{
  "event_id": "evt-1001",
  "event_type": "task.attempt_failed",
  "occurred_at": "2026-10-23T16:00:00Z",
  "task_id": "task-video-101",
  "worker_id": "worker-1",
  "assignment_id": "asgn-45",
  "attempt_number": 1,
  "failure": {
    "code": "EXECUTION_TIMEOUT",
    "message": "Task exceeded execution deadline of 10.0s",
    "retryable": true
  },
  "correlation_id": "corr-101"
}
```

### Input B: `worker.unavailable`
Emitted by E2 when a worker stops sending heartbeats or disconnects.

```json
{
  "event_id": "evt-worker-crash-01",
  "event_type": "worker.unavailable",
  "occurred_at": "2026-10-23T16:02:00Z",
  "worker_id": "worker-gamma",
  "reason": "HEARTBEAT_TIMEOUT",
  "last_heartbeat_at": "2026-10-23T15:59:00Z",
  "correlation_id": "corr-worker-gamma"
}
```

---

## 5. Downstream Commands Emitted by E3

### Output A: Re-queue Request to E1
```json
{
  "task_id": "task-video-101",
  "attempt_number": 2,
  "available_at": "2026-10-23T16:00:01Z",
  "reason": "EXECUTION_TIMEOUT",
  "idempotency_key": "recover-task-video-101-attempt-1",
  "correlation_id": "corr-101"
}
```

### Output B: Status Update Command to E4
- **When Re-queued (Eligible):**
  ```json
  {
    "task_id": "task-video-101",
    "status": "WAITING",
    "current_attempt": 2,
    "terminal": false,
    "recovery_reason": "EXECUTION_TIMEOUT",
    "last_recovery_at": "2026-10-23T16:00:01Z"
  }
  ```
- **When Exhausted or Non-Retryable:**
  ```json
  {
    "task_id": "task-flaky-401",
    "status": "FAILED",
    "current_attempt": 3,
    "terminal": true,
    "recovery_reason": "MAX_ATTEMPTS_EXCEEDED: Completed 3 of 3 allowed attempts",
    "last_recovery_at": "2026-10-23T16:00:04Z"
  }
  ```

### Output C: Durable Audit Record
```json
{
  "recovery_id": "rec-6c3aacd98057",
  "task_id": "task-video-101",
  "outcome": "REQUEUED",
  "failed_attempt": 1,
  "next_attempt": 2,
  "reason": "RETRYABLE_FAILURE: EXECUTION_TIMEOUT (Scheduling attempt 2/3 in 1.00s)",
  "recorded_at": "2026-10-23T16:00:01Z",
  "correlation_id": "corr-101",
  "idempotency_key": "recover-task-video-101-attempt-1"
}
```

Supported outcomes: `REQUEUED`, `RETRY_SCHEDULED`, `TERMINAL_FAILURE`, `ALREADY_COMPLETED`, `DUPLICATE_EVENT`, `RECOVERY_ERROR`, `SKIPPED_INELIGIBLE`.

---

## 6. Project Directory Layout

```
distributed_job_queue/
├── failure_recovery_engine/          # Engine 3 (Our Component)
│   ├── __init__.py                   # Package exports
│   ├── clock.py                      # Clock abstraction (SystemClock vs SimulatedClock)
│   ├── config.py                     # RecoveryConfig (retry limits, delays, error sets)
│   ├── engine.py                     # FailureRecoveryEngine core orchestrator
│   ├── metrics.py                    # RecoveryMetrics collector & exporter
│   ├── models.py                     # Pydantic v2 schemas for events, commands, models
│   ├── policy.py                     # RetryPolicy, BackoffCalculator, FailureClassifier
│   ├── service.py                    # FastAPI REST HTTP microservice wrapper
│   └── store.py                      # SQLite durable deduplication & audit store
├── interfaces/                       # Standard contracts for integration
│   ├── __init__.py
│   ├── queue_engine.py               # IQueueDispatchEngine (E1 interface)
│   ├── status_engine.py              # IResultStatusEngine (E4 interface)
│   └── worker_coordination.py        # IWorkerCoordinationEngine (E2 interface)
├── mocks/                            # In-memory mock adapters for testing & local development
│   ├── __init__.py
│   ├── mock_queue_engine.py          # MockE1 with fault-injection (timeouts, lost ACKs)
│   ├── mock_status_engine.py         # MockE4 status & history tracker
│   └── mock_worker_coordination.py   # MockE2 worker failure trigger
├── tests/                            # Automated test suite
│   ├── conftest.py                   # Pytest fixtures
│   ├── test_all_15_scenarios.py      # Verification of all 15 specification requirements
│   ├── test_policy_and_backoff.py    # Policy and backoff unit tests
│   └── test_service_api.py           # REST API endpoint tests
├── demo.py                           # Full multi-scenario terminal demonstration
├── requirements.txt                  # Python dependencies
└── README.md                         # Comprehensive documentation
```

---

## 7. Setup & Installation

### Requirements
- Python 3.10+ (tested on Python 3.13)
- Dependencies installed via `pip`:
  ```bash
  pip install -r requirements.txt
  ```

---

## 8. Running the Automated Tests

Run the full test suite using `pytest`:

```bash
python -m pytest tests -v
```

### Coverage of All 15 Required Scenarios:
1. `test_scenario_01_retryable_failure_results_in_requeue`: Transient failure triggers re-queue and sets status to `WAITING`.
2. `test_scenario_02_failed_attempt_increments_attempt_number`: Attempt 1 -> 2, Attempt 2 -> 3.
3. `test_scenario_03_task_succeeds_after_being_retried`: End-to-end recovery where retried task is claimed and completed.
4. `test_scenario_04_task_marked_failed_when_attempts_exhausted`: Total attempts reach limit (3) -> task marked `FAILED`.
5. `test_scenario_05_non_retryable_error_is_not_retried`: `INVALID_INPUT` / `retryable=False` immediately marked `FAILED` without requeue.
6. `test_scenario_06_worker_unavailable_identifies_multiple_affected_tasks`: Identifies all orphaned tasks on crashed worker and requeues each.
7. `test_scenario_07_already_completed_tasks_are_not_requeued`: Fast completion race condition check suppresses requeue.
8. `test_scenario_08_duplicate_events_do_not_create_duplicate_requeues`: Same `event_id` received twice is suppressed.
9. `test_scenario_09_two_concurrent_recovery_events_do_not_schedule_twice`: Multi-threaded race condition protected by SQLite atomic lock.
10. `test_scenario_10_e1_fails_or_times_out_requeue_request`: Bounded retries on downstream timeout before logging `RECOVERY_ERROR`.
11. `test_scenario_11_e4_fails_or_times_out_status_update`: Downstream status failure handled with bounded retry without crash.
12. `test_scenario_12_acknowledgement_lost_after_queue_operation_succeeds`: Idempotency key prevents duplicate queue insertion on dropped ACK.
13. `test_scenario_13_malformed_events_handled_safely`: Missing fields / negative numbers rejected safely without process termination.
14. `test_scenario_14_process_restart_preserves_pending_recovery`: Engine restart reconciles pending recoveries from SQLite.
15. `test_scenario_15_backoff_calculations_and_max_delays_are_correct`: Verifies $1.0\text{s}, 2.0\text{s}, 4.0\text{s}, 8.0\text{s}, 16.0\text{s}$, and $30.0\text{s}$ ceiling.

---

## 9. Running the Interactive Demo

Execute the standalone demonstration script:

```bash
python demo.py
```

The script runs 5 live scenarios:
- **Scenario 1:** Transient `EXECUTION_TIMEOUT` recovered and completed on next attempt.
- **Scenario 2:** Heartbeat loss triggers multi-task crash recovery.
- **Scenario 3:** Non-retryable `INVALID_INPUT` triggers immediate terminal `FAILED`.
- **Scenario 4:** 3 attempts exhausted triggers `FAILED`.
- **Scenario 5:** Duplicate event arrives and is safely ignored.

---

## 10. Running as a REST Microservice

If the other team members build their engines as HTTP microservices, E3 can run as a standalone FastAPI service:

```bash
uvicorn failure_recovery_engine.service:app --host 0.0.0.0 --port 8003 --reload
```

Endpoints available:
- `POST /events/task-attempt-failed`: Webhook for task attempt failure.
- `POST /events/worker-unavailable`: Webhook for worker failure.
- `GET /health`: Service health and active configuration.
- `GET /metrics`: JSON metrics snapshot.
- `GET /recoveries/{task_id}`: Audit history for a specific task.
- `GET /recoveries`: All recovery audit logs.

---

## 11. Team Integration Guide

When the team members for E1, E2, and E4 provide their actual implementations:
1. **Engine 1 (Queue & Dispatch - Mansi):** Implement `interfaces/queue_engine.py` using your queue broker or database client (e.g., Redis, RabbitMQ, PostgreSQL, or SQLite).
2. **Engine 2 (Worker Coordination - Shravya):** Point your heartbeat detector's failure webhook to call `engine.handle_worker_unavailable(event)`.
3. **Engine 4 (Result & Status - Tanmayee):** Implement `interfaces/status_engine.py` connecting to your task status and result store.
4. Pass your concrete engine adapters directly into `FailureRecoveryEngine(queue_engine=..., status_engine=..., worker_engine=...)`.
