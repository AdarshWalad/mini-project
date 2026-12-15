# Distributed Job Queue & Task Processing System

**Course:** Mini Project (25ECAC214) — V Semester, 2025–26  
**Institution:** KLE Technological University — Department of Computer Science & Artificial Intelligence Engineering  
**Guide:** Ms. Pooja Shettar  
**Team 11:**
- Mansi D (USN: 01fe24bci115) — *Engine 1: Job Queue & Dispatch Engine*
- Shravya A (USN: 01fe24bci001) — *Engine 2: Worker Coordination Engine*
- Adarsh W (USN: 01fe24bci071) — *Engine 3: Failure Recovery Engine*
- Tanmayee K (USN: 01fe24bci007) — *Engine 4: Result & Status Engine*

---

## 1. Project Objective

In a distributed task-processing architecture, tasks submitted by producers must be persisted durably, claimed atomically, dispatched to healthy worker nodes, and tracked throughout their lifecycle. Interrupted tasks—due to execution timeouts, worker crashes, network partitions, or lease expirations—must be automatically recovered without silent job loss or duplicate executions corrupting state.

This system implements a production-grade **Distributed Job Queue & Task Processing System** built from scratch across four logically independent engines operating in a modular monolith backend, accompanied by autonomous worker processes, an HTTP Producer Client SDK, and a real-time React/TypeScript monitoring dashboard.

---

## 2. Four-Engine Architecture & Separation of Concerns

```text
                  PRODUCER / CLIENT SDK
                            |
                     (submitTask)
                            v
             +------------------------------+
             | E1 — JOB QUEUE & DISPATCH    |
             |------------------------------|
             | • Persistent Task Queue      |
             | • SELECT ... FOR UPDATE      |
             |   SKIP LOCKED atomic claims  |
             | • Assignment & Delivery      |
             | • Re-queue interface         |
             +------------------------------+
                            |
               (tryAcquireWorker reservation)
                            v
             +------------------------------+
             | E2 — WORKER COORDINATION     |
             |------------------------------|
             | • Worker Registry            |
             | • Periodic Heartbeats        |
             | • Concurrency Limit Guard    |
             | • Liveness Detection         |
             +------------------------------+
                            |
                 (poll / acknowledge)
                            v
                    AUTONOMOUS WORKERS
               (Worker 1, Worker 2, ...)
                            |
           (task.started / task.completed / task.failed)
                            v
             +------------------------------+
             | E4 — RESULT & STATUS         |
             |------------------------------|
             | • Authoritative Task Status  |
             | • Chronological Attempts     |
             | • Deduplicated Results Store |
             | • Monotonic State Machine    |
             +------------------------------+
                            |
                (failure / crash events)
                            v
             +------------------------------+
             | E3 — FAILURE RECOVERY        |
             |------------------------------|
             | • Retry Eligibility Check    |
             | • Bounded Exponential Backoff|
             | • Event Deduplication Inbox  |
             | • Durable Audit Ledger       |
             +------------------------------+
                 |                     |
     (requeueTask)                     (updateTaskStatus: FAILED)
                 v                     v
              E1 Queue             E4 Status
```

### Strict Engine Responsibilities & Boundaries

| Engine | Primary Scope | Permitted Outbound Calls | Forbidden Actions |
|---|---|---|---|
| **E1: Job Queue & Dispatch** | Persistent queue storage, priority ordering, delayed scheduling, atomic claims (`SKIP LOCKED`), worker assignment tracking, assignment lease monitoring, re-queuing. | Calls E2 (`getAvailableWorkers`, `tryAcquireWorker`, `releaseWorker`); notifies E4 (`registerTask`). | **Never** decides retry limits or backoff policies; **never** alters E4 authoritative status. |
| **E2: Worker Coordination** | Worker registration, periodic heartbeat reception, liveness health checks, worker states (`AVAILABLE`, `BUSY`, `UNAVAILABLE`, `DISCONNECTED`), capacity reservations. | Emits `worker.unavailable` events to E3. | **Never** manages task queues; **never** makes retry decisions; **never** inspects task payloads. |
| **E3: Failure Recovery** | Failure event processing, retry eligibility evaluation, bounded exponential backoff calculation, event deduplication, recovery audit logging, startup crash reconciliation. | Calls E1 (`requeueTask`, `getActiveTasksForWorker`); calls E4 (`getTaskStatus`, `updateTaskStatus`). | **Never** writes directly to E1 queue tables; **never** maintains a separate heartbeat monitor; **never** alters worker registrations. |
| **E4: Result & Status** | Authoritative ground truth for task state (`WAITING`, `RUNNING`, `COMPLETED`, `FAILED`), execution attempt timeline, final result storage. | Receives events from Workers, E1, and E3. | **Never** re-queues tasks; **never** selects workers; **never** downgrades `COMPLETED` tasks upon late failure events. |

---

## 3. Technology Stack

- **Backend:** Node.js v24+, TypeScript 5.7, Fastify v5 (REST APIs, CORS, SSE), Pino structured logging.
- **ORM & Database:** Prisma ORM v6, PostgreSQL 16 (in Docker Compose) with native `SELECT FOR UPDATE SKIP LOCKED` atomic row locking.
- **Frontend Dashboard:** React 18, TypeScript, Vite 6, Tailwind CSS v3, Recharts, Lucide Icons.
- **Worker Execution:** Autonomous Node.js worker processes communicating over standard HTTP REST APIs.
- **Testing Framework:** Vitest v2 (52 unit and integration tests).

---

## 4. Workflows & Architecture Diagrams

### A. End-to-End Successful Task Execution Flow

```mermaid
sequenceDiagram
    autonumber
    actor Producer
    participant E1 as E1: Job Queue
    participant E2 as E2: Worker Coordination
    participant Worker
    participant E4 as E4: Result & Status

    Producer->>E1: POST /api/tasks (payload, idempotency_key)
    E1->>E4: registerTask(taskId, WAITING)
    E1-->>Producer: 201 Accepted (task_id)
    Note over E1: Stored in queue_jobs (status=WAITING)

    loop Dispatcher Loop
        E1->>E2: getAvailableWorkers()
        E2-->>E1: [worker-001]
        E1->>E2: tryAcquireWorker(worker-001, asgn-001)
        E2-->>E1: true (acquired slot)
        E1->>E1: SELECT FOR UPDATE SKIP LOCKED (claim job)
        E1->>E1: Create task_assignments & worker_deliveries
    end

    Worker->>E1: GET /api/workers/worker-001/tasks (poll)
    E1-->>Worker: [asgn-001, task-001]
    Worker->>E1: POST /api/assignments/asgn-001/acknowledge
    Worker->>E4: POST /api/events/task-started (status -> RUNNING)

    Note over Worker: Executes actual payload logic

    Worker->>E4: POST /api/events/task-completed (output result)
    Note over E4: Records result, status -> COMPLETED
    Worker->>E1: POST /api/assignments/asgn-001/complete
    E1->>E2: releaseWorker(worker-001, asgn-001)
```

### B. Failure Recovery & Automatic Retry Workflow

```mermaid
sequenceDiagram
    autonumber
    participant Worker
    participant E4 as E4: Result & Status
    participant E3 as E3: Failure Recovery
    participant E1 as E1: Job Queue

    Worker->>E4: POST /api/events/task-failed (EXECUTION_TIMEOUT)
    E4->>E4: Record attempt FAILED (overall status remains unchanged)
    Worker->>E3: POST /api/events/task-failure (emits attempt failed)
    
    E3->>E3: Check duplicate event in recovery_event_inbox
    E3->>E4: Query getTaskStatus(taskId)
    E3->>E3: Evaluate RetryPolicy: attempt < max_attempts (3)?
    Note over E3: Calculate exponential delay:<br/>delay = initial * (2 ^ (attempt - 1))
    
    E3->>E1: POST /api/internal/tasks/:taskId/requeue (available_at, idempotency_key)
    E1->>E1: Insert queue_job (attempt 2, available_at)
    E1-->>E3: Requeue accepted
    E3->>E4: updateTaskStatus(taskId, WAITING, nextAttempt=2)
    E3->>E3: Commit recovery record to recovery_records
```

### C. Worker Heartbeat Timeout & Crash Recovery Workflow

```mermaid
sequenceDiagram
    autonumber
    participant Worker
    participant E2 as E2: Worker Coordination
    participant E3 as E3: Failure Recovery
    participant E1 as E1: Job Queue
    participant E4 as E4: Result & Status

    Worker-x E2: Heartbeat stops arriving (crashes / disconnects)
    Note over E2: Background monitor detects:<br/>lastHeartbeatAt < (now - timeout)
    E2->>E2: Mark worker status = UNAVAILABLE
    E2->>E3: Emit worker.unavailable event

    E3->>E1: getActiveTasksForWorker(workerId)
    E1-->>E3: [asgn-001, task-001]
    E3->>E4: getTaskStatus(task-001)
    
    alt Task is already COMPLETED
        E3->>E3: Log ALREADY_COMPLETED and skip
    else Task is interrupted (RUNNING or WAITING)
        E3->>E3: Synthesize task failure (WORKER_CRASH)
        E3->>E1: requeueTask(task-001, attempt=2)
        E3->>E4: updateTaskStatus(task-001, WAITING)
    end
```

### D. Retry Exhaustion (Terminal Failure) Workflow

```mermaid
sequenceDiagram
    autonumber
    participant Worker
    participant E4 as E4: Result & Status
    participant E3 as E3: Failure Recovery

    Worker->>E4: Attempt 3 fails (ALWAYS_FAIL)
    Worker->>E3: POST /api/events/task-failure (attempt 3)
    E3->>E4: getTaskStatus(taskId)
    E3->>E3: Evaluate: attempt 3 >= max_attempts (3)
    Note over E3: Terminal Failure: Retry Exhausted
    E3->>E4: updateTaskStatus(taskId, FAILED, reason="MAX_ATTEMPTS_EXCEEDED")
    E3->>E3: Commit TERMINAL_FAILURE audit record
    Note over E4: All 3 attempt records & error reasons preserved!
```

---

## 5. Database Schema & Engine Ownership

Organized in PostgreSQL via Prisma (`prisma/schema.prisma`):

| Engine | Tables Owned | Key Fields & Constraints |
|---|---|---|
| **E1** | `queue_jobs`<br/>`task_assignments`<br/>`worker_deliveries`<br/>`task_submission_idempotency`<br/>`requeue_requests` | `uq_queue_task_attempt` on `(task_id, attempt_number)`<br/>`idx_queue_dispatch` on `(status, available_at, priority)`<br/>`idx_assignment_lease` on `(status, lease_expires_at)` |
| **E2** | `workers`<br/>`worker_reservations`<br/>`worker_events` | `workers` primary key `id`<br/>`concurrency_limit` and `current_assignments`<br/>`unique(assignment_id)` on `worker_reservations` |
| **E3** | `recovery_records`<br/>`recovery_event_inbox`<br/>`recovery_history` | `unique(event_id)` on `recovery_records` and `recovery_event_inbox`<br/>`unique(idempotency_key)` on `recovery_records` |
| **E4** | `tasks`<br/>`task_attempts`<br/>`task_results`<br/>`processed_events` | `tasks` authoritative status (`WAITING`, `RUNNING`, `COMPLETED`, `FAILED`)<br/>`uq_attempt_task_number` on `(task_id, attempt_number)`<br/>`unique(task_id)` on `task_results` |
| **Integration** | `outbox_events` | Transactional outbox for guaranteed event publishing between engines |

---

## 6. Project Directory Structure

```text
distributed-job-system/
│
├── apps/
│   ├── api/                                # Backend Fastify API (Modular Monolith)
│   │   ├── src/
│   │   │   ├── config/index.ts             # Central typed configuration
│   │   │   ├── database/                   # Prisma client singleton & structured pino logger
│   │   │   ├── engines/
│   │   │   │   ├── e1-job-queue/           # E1: Persistent queue, SELECT FOR UPDATE SKIP LOCKED
│   │   │   │   ├── e2-worker-coordination/ # E2: Worker registry, heartbeats, reservations
│   │   │   │   ├── e3-failure-recovery/    # E3: Retry policies, exponential backoff, requeue
│   │   │   │   └── e4-result-status/       # E4: Authoritative task status, attempts, results
│   │   │   ├── routes/index.ts             # REST API endpoints for all engines
│   │   │   └── server.ts                   # Fastify server bootstrap & engine lifecycle
│   │   ├── tests/
│   │   │   ├── setup.ts                    # Vitest environment setup
│   │   │   ├── unit/e3-policy.test.ts      # Unit tests for backoff and retry rules
│   │   │   └── integration/
│   │   │       ├── engines.test.ts         # Integration tests across all 4 engines
│   │   │       └── acceptance.test.ts      # 14 mandatory acceptance test scenarios
│   │   ├── package.json
│   │   └── tsconfig.json
│   │
│   ├── worker/                             # Autonomous Worker Process
│   │   ├── src/
│   │   │   ├── handlers/task-handlers.ts   # Real execution: ADDITION, TEXT, DATA, FAIL_ONCE, ALWAYS_FAIL
│   │   │   └── worker.ts                   # Polling, heartbeats, lease renewal, E4 reporting
│   │   ├── package.json
│   │   └── tsconfig.json
│   │
│   └── web/                                # React Monitoring Dashboard
│       ├── src/
│       │   ├── components/                 # MetricCard, Sidebar, StatusBadge
│       │   ├── hooks/usePolling.ts         # Real-time auto-refresh hook
│       │   ├── pages/
│       │   │   ├── OverviewPage.tsx        # Cluster summary metrics & status charts
│       │   │   ├── QueuePage.tsx           # Queue depth, priorities, delayed jobs
│       │   │   ├── WorkersPage.tsx         # Worker statuses, active jobs, heartbeat health
│       │   │   ├── TasksPage.tsx           # Detailed task timeline, attempts, outputs
│       │   │   ├── RecoveryPage.tsx        # E3 recovery ledger, backoff delays, retries
│       │   │   ├── EventsPage.tsx          # Live transactional event stream
│       │   │   └── DemoPage.tsx            # Interactive scenario trigger & simulation controls
│       │   ├── services/api.ts             # Frontend API client
│       │   ├── App.tsx                     # Navigation router & shell
│       │   ├── main.tsx & index.css
│       ├── package.json, vite.config.ts, tailwind.config.js
│
├── packages/
│   └── shared/                             # Shared contracts, types, & Producer Client SDK
│       ├── src/
│       │   ├── types/index.ts              # Typed shared contracts (E1, E2, E3, E4)
│       │   ├── client/producer.ts          # Standalone TaskProducerClient SDK
│       │   └── index.ts
│       ├── package.json
│       └── tsconfig.json
│
├── prisma/
│   ├── schema.prisma                       # Complete database models & relational constraints
│   └── init.sql                            # Docker database initialization
│
├── scripts/
│   ├── demo.ts                             # Automated 5-scenario live terminal demonstration
│   └── producer-demo.ts                    # Standalone producer client SDK demo
│
├── docker-compose.yml                      # PostgreSQL 16 container definition (port 5433)
├── .env.example & .env                     # Environment configuration
├── package.json                            # Root npm scripts & workspace definition
└── README.md                               # Comprehensive documentation
```

---

## 7. Windows Command Prompt Execution Commands

All commands are fully cross-platform and tested in Windows Command Prompt and PowerShell:

### 1. Installation
```powershell
npm install
```

### 2. Start PostgreSQL Database
```powershell
npm run db:up
```
*(Starts the `distributed-job-postgres` container on port 5433 with healthy status checks).*

### 3. Synchronize Database Schema
```powershell
npm run db:migrate
# or
npx prisma db push --schema=prisma/schema.prisma
```

### 4. Build All Packages
```powershell
npm run build
```

### 5. Run Automated Tests
```powershell
npm test
```
*Runs all 52 Vitest unit, integration, and acceptance tests against the live PostgreSQL database.*

### 6. Start Backend API Server
```powershell
npm run dev:api
```
*API runs at `http://localhost:3001`.*

### 7. Start Worker Process(es) (Open in separate terminals)
```powershell
# Worker 1
npm run worker

# Worker 2 (separate terminal)
$env:WORKER_ID="worker-002"; $env:WORKER_NAME="Worker-002"; npm run worker
```

### 8. Start Web Dashboard
```powershell
npm run dev:web
```
*Dashboard opens at `http://localhost:5173`.*

### 9. Run the End-to-End Live Terminal Demonstration
```powershell
npm run demo
```

### 10. Run the Standalone Producer Client SDK Demonstration
```powershell
npx tsx scripts/producer-demo.ts
```

---

## 8. REST API Reference

### E1 — Queue & Task Submission
- `POST /api/tasks` — Submit task (`task_type`, `payload`, `priority`, `idempotency_key`, `delay_ms`).
- `GET /api/queue` — Query active queue entries.
- `GET /api/queue/stats` — Queue depth, waiting, claimed, and delayed counts.
- `GET /api/tasks/:taskId/assignments` — List assignment records for a task.
- `GET /api/workers/:workerId/tasks` — Worker polls for dispatched assignments.
- `GET /api/assignments/:assignmentId` — Get assignment details with task payload.
- `POST /api/assignments/:assignmentId/acknowledge` — Worker acknowledges delivery receipt.
- `POST /api/assignments/:assignmentId/renew` — Worker renews assignment lease.
- `POST /api/assignments/:assignmentId/complete` — Mark assignment completed and release worker slot.
- `POST /api/assignments/:assignmentId/fail` — Mark assignment failed and release worker slot.
- `POST /api/internal/dispatch` — Trigger dispatch loop.
- `POST /api/internal/tasks/:taskId/requeue` — E3 requests task re-queue.

### E2 — Worker Coordination
- `POST /api/workers/register` — Register worker node (`worker_id`, `worker_name`, `concurrency_limit`).
- `POST /api/workers/:workerId/heartbeat` — Receive periodic heartbeat.
- `GET /api/workers` — List all registered workers with status.
- `GET /api/workers/available` — Query workers with available capacity.
- `GET /api/workers/:workerId` — Query specific worker details.
- `DELETE /api/workers/:workerId` — Gracefully deregister worker.
- `POST /api/workers/:workerId/simulate-failure` — Fault injection: trigger simulated heartbeat loss.

### E3 — Failure Recovery
- `POST /api/events/task-failure` — Ingest task execution attempt failure event.
- `POST /api/events/worker-unavailable` — Ingest worker crash / heartbeat loss event.
- `GET /api/recovery/history` — Audit log of all recovery decisions.
- `GET /api/recovery/:taskId` — Recovery history for a specific task.

### E4 — Result & Status
- `GET /api/tasks` — List all tasks with optional status filter.
- `GET /api/tasks/:taskId` — Authoritative task status record.
- `GET /api/tasks/:taskId/attempts` — Chronological execution attempt history.
- `GET /api/tasks/:taskId/result` — Authoritative final result output.
- `POST /api/events/task-started` — Worker reports execution start (`RUNNING`).
- `POST /api/events/task-completed` — Worker reports execution success (`COMPLETED`).
- `POST /api/events/task-failed` — Worker reports attempt failure.
- `POST /api/events/recovery` — Update task status after recovery decision.

### Dashboard Observability APIs
- `GET /api/dashboard/summary` — Aggregated cluster metrics across all four engines.
- `GET /api/dashboard/events` — Unified transactional event stream.
- `GET /api/dashboard/recovery` — Recovery metrics and recent audit history.
- `GET /api/events/stream` — Server-Sent Events (SSE) live metric stream.
- `POST /api/demo/submit-task` — Quick task submit helper for UI controls.

---

## 9. Verification & Test Results

### Vitest Test Suite Execution Summary
Executed on live PostgreSQL database:

```text
Test Files  3 passed (3)
     Tests  52 passed (52)
  Duration  3.84s
```

### Test Suites Breakdown

1. **`tests/unit/e3-policy.test.ts` (24 tests):**
   - Exponential backoff calculation ($1\text{s}, 2\text{s}, 4\text{s}, 8\text{s}$, capped at $30\text{s}$).
   - Bounded delay ceilings and configurable multiplier scaling.
   - Classification of retryable (`EXECUTION_TIMEOUT`, `WORKER_CRASH`, `LEASE_EXPIRED`) vs non-retryable (`INVALID_INPUT`, `VALIDATION_ERROR`) errors.
   - Respect for explicit `failure.retryable` overrides.
   - 1-based attempt numbering consistency ($1 \to 2$, $2 \to 3$, $3 \to \text{exhausted}$).

2. **`tests/integration/engines.test.ts` (23 tests):**
   - E4: Task registration with `WAITING` status and durable idempotency.
   - E4: Transition to `RUNNING` on task start and prevention of stale overwrites on `COMPLETED`.
   - E4: Result persistence and chronological attempt ordering.
   - E2: Worker registration, heartbeat reception, and capacity acquisition.
   - E2: Concurrency limit enforcement (cannot exceed configured slot limit).
   - E2: Safe release of worker capacity upon assignment completion.
   - E1: Persistent queue submission, duplicate submission rejection via idempotency keys.
   - E1: Delayed availability timestamps (tasks are not claimed before `available_at`).
   - E1: Idempotent re-queue operations from E3.
   - E3: Deduplication of repeat failure events via `recovery_event_inbox`.
   - E3: Skipping recovery for tasks already completed before worker crashes.
   - E3: Terminal failure transitions when retry limits are reached.

3. **`tests/integration/acceptance.test.ts` (5 tests covering all 14 mandatory criteria):**
   - Criteria 1: Task persists in PostgreSQL and survives application restarts while queued.
   - Criteria 2: Worker receives assignment, acknowledges delivery, and transitions delivery state to `ACKNOWLEDGED`.
   - Criteria 3–9: Worker 1 crashes while executing attempt 1 $\to$ E2 marks unavailable $\to$ E3 inspects E4 $\to$ E3 requests re-queue with exponential backoff $\to$ E1 creates attempt 2 $\to$ Worker 2 claims attempt 2 $\to$ Execution succeeds.
   - Criteria 10: E4 stores exactly one authoritative final result record.
   - Criteria 11–12: Duplicate/repeated completion events (lost network ACK) do not corrupt results or overwrite statuses.
   - Criteria 13–14: Multiple workers process tasks concurrently without race conditions or duplicate claims using `SELECT FOR UPDATE SKIP LOCKED`.

---

## 10. Live Demonstration Results

Running `npm run demo` executes the complete system against live workers and PostgreSQL:

```text
════════════════════════════════════════════════════════════
  DISTRIBUTED JOB QUEUE SYSTEM — DEMO
  KLE Technological University — Team 11
  Mini Project: 25ECAC214
════════════════════════════════════════════════════════════
[SYSTEM] API connection established ✓
[E2] Workers registered: 2 available

  SCENARIO 1: Successful Task Execution
  ---------------------------------------------------------
  [E1] Task submitted: task-69fa304b [ADDITION]
  [E4] Initial status: WAITING
  [E4] Task COMPLETED ✓
  [E4] Result: {"operation":"sum","values":[10,20,30,40,50],"result":150}
  [E4] Duration: 191ms

  SCENARIO 2: Failure → Automatic Retry
  ---------------------------------------------------------
  [E1] Task submitted: task-3b2509e3 [FAIL_ONCE]
  [E4] Status after attempt 1: WAITING
  [E3] Recovery engine processing failure...
  [E3] Calculating retry delay (1000ms)...
  [E3] Re-queuing through E1...
  [E4] Task COMPLETED on retry ✓
  [E4] Total attempts: 2
  [E4] Final result: {"message":"Succeeded on attempt 2 after failing 1 time(s)"}

  SCENARIO 3: Worker Heartbeat Timeout & Recovery
  ---------------------------------------------------------
  [E2] Target worker for simulation: worker-002
  [E1] Task submitted: task-78a3f601 [DATA_PROCESSING]
  [E2] Simulating heartbeat failure for: worker-002
  [E2] Worker marked UNAVAILABLE: worker-002
  [E3] Received worker-unavailable event
  [E3] Retrieving active tasks from E1...
  [E3] Re-queued orphaned task to available worker (worker-001)
  [E4] Task completed successfully on healthy worker ✓

  SCENARIO 4: Retry Exhaustion (ALWAYS_FAIL)
  ---------------------------------------------------------
  [E1] Task submitted: task-ccfa720b [ALWAYS_FAIL]
  [E4] Attempt 1: FAILED — SIMULATED_ERROR
  [E4] Attempt 2: FAILED — SIMULATED_ERROR
  [E4] Attempt 3: FAILED — SIMULATED_ERROR
  [E4] Task permanently FAILED ✓ (3 of 3 attempts used)
  [E3] Preserved complete diagnostic history in E4 & E3 audit tables.

  SCENARIO 5: Concurrent Task Execution
  ---------------------------------------------------------
  [E1] Submitting 5 tasks concurrently across workers...
  [E4] 5/5 tasks completed without contention or double claims ✓
```

---

## 11. Delivery Guarantees & Fault Tolerance

- **At-Least-Once Delivery:** Every task is durably saved in PostgreSQL before the producer receives an acceptance response. If a worker disconnects before completing execution, the assignment lease expires or E2's heartbeat detector flags the worker as `UNAVAILABLE`, prompting E3 to re-queue the task for subsequent dispatch.
- **Durable Idempotency:** Duplicate task submissions with identical idempotency keys return existing task records without queue duplication. Duplicate failure and completion events are deduplicated via `recovery_event_inbox` and `processed_events`.
- **Atomic Queue Claims:** Concurrent dispatchers use PostgreSQL row-level locks (`SELECT FOR UPDATE SKIP LOCKED`) so two dispatchers cannot claim or assign the same task attempt.
- **Monotonic Status Integrity:** E4 maintains strict monotonic state transitions (`WAITING` $\to$ `RUNNING` $\to$ `COMPLETED` / `FAILED`). Late or out-of-order failure events are prohibited from overwriting an already `COMPLETED` task.

---

## 12. Known Limitations

1. **In-Memory Timer Fallbacks:** The periodic dispatcher loop runs on a 1-second polling cadence in the API server. In a multi-instance backend deployment, a shared advisory lock or Redis distributed lock would be required to prevent overlapping dispatch loops.
2. **WebSocket / SSE Backpressure:** The current `/api/events/stream` endpoint polls PostgreSQL every 2 seconds to emit Server-Sent Events to connected browsers; native PostgreSQL `LISTEN/NOTIFY` could be incorporated for sub-millisecond pub/sub.
