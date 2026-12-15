# Distributed Job Queue & Task Processing System
## Complete Master Project Details, Code Walkthrough & History

> **Institution:** KLE Technological University — Department of Computer Science & Artificial Intelligence Engineering  
> **Course:** Mini Project (`25ECAC214`) — V Semester, 2025–26  
> **Guide:** Ms. Pooja Shettar  
> **Team 11:**
> - **Mansi D** (`01fe24bci115`) — *Engine 1 (E1): Job Queue & Dispatch Engine*
> - **Shravya A** (`01fe24bci001`) — *Engine 2 (E2): Worker Coordination Engine*
> - **Adarsh W** (`01fe24bci071`) — *Engine 3 (E3): Failure Recovery Engine*
> - **Tanmayee K** (`01fe24bci007`) — *Engine 4 (E4): Result & Status Engine*

---

## 1. Project Identity & Core Architecture

| Field | Value |
|-------|-------|
| **Project Name** | Distributed Job Queue & Task Processing System |
| **Package Name** | `distributed-job-system` (`v1.0.0`, private npm workspace monorepo) |
| **Architecture Pattern** | Four-Engine Modular Monolith (API/Broker) + Independent OS Worker Processes + Shared PostgreSQL 16 + React Dashboard |
| **Synchronization Medium** | PostgreSQL ACID Transactions, `SELECT ... FOR UPDATE SKIP LOCKED`, Row-level `FOR UPDATE`, Unique Constraints, and Transactional Outbox |
| **Inter-Process Communication** | HTTP/1.1 REST (JSON over TCP port `3001`), Server-Sent Events (`/api/events/stream`), PostgreSQL binary wire protocol (TCP port `5433`) |

---

## 2. Project History & Evolution

The codebase preserves the complete engineering evolution across **three distinct phases**:

### Phase 1 — Standalone Engine 3 Prototype & Interface Contracts (Python)
Originally, **Engine 3 (Failure Recovery Engine)** was designed, specified, and stress-tested independently in Python before full-system integration:
- **Core Module:** [failure_recovery_engine/engine.py](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/failure_recovery_engine/engine.py) (`FailureRecoveryEngine`, 546 lines), plus `policy.py` (`RetryPolicy`), `store.py` (SQLite `RecoveryStore`), `models.py` (Pydantic contracts), `clock.py` (`Clock` / `SystemClock` for deterministic time testing), `config.py` (`RecoveryConfig`), `metrics.py` (`RecoveryMetrics`), and `service.py` (FastAPI/Uvicorn REST adapter).
- **Abstract Interfaces & Mocks:** [interfaces/](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/interfaces/queue_engine.py) (`IQueueDispatchEngine`, `IWorkerCoordinationEngine`, `IResultStatusEngine`) and [mocks/](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/mocks/mock_queue_engine.py) allowed E3 to be verified in isolation against strict boundary contracts.
- **Verification Artifacts:** `demo.py`, `requirements.txt` (`pydantic>=2.0.0`, `pytest>=8.0.0`, `fastapi>=0.110.0`, `uvicorn>=0.28.0`, `httpx>=0.27.0`), `ENGINE_3_README.md`, and pytest suites under [tests/](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/tests/test_all_15_scenarios.py) (`test_all_15_scenarios.py`, `test_policy_and_backoff.py`, `test_service_api.py`, `conftest.py`).

### Phase 2 — Full-Stack 4-Engine TypeScript Monolith & PostgreSQL Migration
All four engines (E1–E4) were unified into a single TypeScript monorepo backed by PostgreSQL 16:
- **Backend API & Engines (`apps/api`):** Fastify 5 modular monolith hosting `E1JobQueueEngine`, `E2WorkerCoordinationEngine`, `E3FailureRecoveryEngine`, and `E4ResultStatusEngine` sharing a single `PrismaClient` connection pool.
- **Autonomous Worker Processes (`apps/worker`):** Standalone Node.js OS processes polling for dispatched assignments, renewing leases, executing payloads (`ADDITION`, `TEXT_PROCESSING`, `DATA_PROCESSING`, `FAIL_ONCE`, `ALWAYS_FAIL`), and reporting completion/failure via REST.
- **Shared SDK & Contracts (`packages/shared`):** Strongly typed interfaces (`TaskContract`, `AssignmentContract`, `WorkerContract`, `RecoveryResult`) and `TaskProducerClient`.
- **Monitoring Dashboard (`apps/web`):** React 18 + Vite 6 + Tailwind CSS + Recharts UI with live Overview, Queue, Workers, Tasks, Recovery, Events, and interactive Demo Controls pages.
- **Database (`prisma/schema.prisma` + `docker-compose.yml`):** 16 PostgreSQL models (11 enums) migrating E3's SQLite ledger and E1/E2/E4 stores into unified ACID schemas.

### Phase 3 — Hardening, Bug Fixes & Automated Verification
During end-to-end integration and acceptance testing:
1. **Test Cleanup FK Ordering Fix:** Fixed foreign-key violations (`task_attempts_task_id_fkey` and `worker_reservations_worker_id_fkey`) in `acceptance.test.ts` and `engines.test.ts` by introducing `cleanupTask()` (deleting child records before `tasks`) and `cleanupWorker()` (transitioning workers to `DISCONNECTED` and deleting `worker_reservations` & `worker_events` first).
2. **E1 QueueJob Failure Synchronization Fix:** Updated `failAssignment()` and `checkExpiredLeases()` in [e1-job-queue/engine.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/src/engines/e1-job-queue/engine.ts) so `queue_jobs.status` is updated to `FAILED` inside the same transaction as `task_assignments`.
3. **Automation & Build Scripts:** Added Windows batch launchers (`start-system.bat`, `run-demo.bat`, `run-tests.bat`), compiled TypeScript `dist/` artifacts, and verified all **52 Vitest tests** and **5 end-to-end demo scenarios**.

---

## 3. Complete Technology Stack (Exact Package Versions)

| Workspace / Layer | Package / Tool | Exact Version | Purpose |
|-------------------|----------------|---------------|---------|
| **Root Monorepo** | npm Workspaces | `apps/*`, `packages/*` | Unified scripts & workspace linking |
| | `typescript` | `^5.7.2` | Strict static typing across all packages |
| | `concurrently` | `^9.1.0` | Parallel `dev:api` + `dev:web` startup |
| | `rimraf` | `^6.0.1` | Cross-platform `dist`/`node_modules` clean |
| **API (`@distributed-job-system/api`)** | `fastify` | `^5.1.0` | High-speed HTTP REST + SSE server |
| | `@fastify/cors` | `^10.0.1` | Cross-origin requests from Vite `:5173` |
| | `@fastify/websocket` | `^11.0.1` | WebSocket plugin dependency |
| | `@prisma/client` / `prisma` | `^6.0.1` (CLI `6.19.3`) | Type-safe PostgreSQL ORM & migrations |
| | `zod` | `^3.23.8` | Request payload schema validation |
| | `pino` / `pino-pretty` | `^9.5.0` / `^13.0.0` | Structured JSON/colored engine logging |
| | `uuid` | `^11.0.3` | UUIDv4 IDs (`task-`, `asgn-`, `rec-`, `corr-`) |
| | `dotenv` | `^16.4.5` | `.env` loading |
| | `tsx` | `^4.19.2` | Dev watch runner (`tsx watch`) |
| | `vitest` / `@vitest/coverage-v8` | `^2.1.8` | Unit, integration, and acceptance test runner |
| **Worker (`@distributed-job-system/worker`)** | `dotenv`, `uuid`, `pino`, `pino-pretty` | Same as API | Autonomous worker CLI & structured logs |
| **Web (`@distributed-job-system/web`)** | `react` / `react-dom` | `^18.3.1` | Component UI |
| | `react-router-dom` | `^6.28.0` | Client-side routing (7 pages) |
| | `recharts` | `^2.13.3` | Dashboard charts |
| | `lucide-react` | `^0.468.0` | UI icon set |
| | `date-fns` | `^4.1.0` | Timestamp formatting |
| | `clsx` | `^2.1.1` | Conditional Tailwind classes |
| | `vite` / `@vitejs/plugin-react` | `^6.0.3` / `^4.3.4` | Dev server (`5173`) + `/api` proxy to `3001` |
| | `tailwindcss` / `postcss` / `autoprefixer` | `^3.4.16` / `^8.4.49` / `^10.4.20` | Utility-first styling |
| **Database Infrastructure** | Docker `postgres:16-alpine` | PostgreSQL 16 | Container `distributed-job-postgres`, host port `5433` → `5432` |
| **Legacy Prototype (Python)** | `pydantic`, `pytest`, `fastapi`, `uvicorn`, `httpx` | `>=2.0` / `>=8.0` / `>=0.110` | Original standalone E3 prototype & 15-scenario tests |

---

## 4. Complete Repository Map (Exact Paths)

```text
distributed_job_queue/
├── apps/
│   ├── api/
│   │   ├── src/
│   │   │   ├── server.ts                              ← Bootstrap, engine wiring, shutdown
│   │   │   ├── config/index.ts                        ← Central env configuration
│   │   │   ├── database/
│   │   │   │   ├── prisma.ts                          ← Singleton PrismaClient pool
│   │   │   │   └── logger.ts                          ← Pino rootLogger + engine child loggers
│   │   │   ├── engines/
│   │   │   │   ├── e1-job-queue/engine.ts             ← E1JobQueueEngine (701 lines)
│   │   │   │   ├── e2-worker-coordination/engine.ts   ← E2WorkerCoordinationEngine (503 lines)
│   │   │   │   ├── e3-failure-recovery/engine.ts      ← E3FailureRecoveryEngine (660 lines)
│   │   │   │   └── e4-result-status/engine.ts         ← E4ResultStatusEngine (466 lines)
│   │   │   └── routes/index.ts                        ← Zod schemas + all API & SSE routes (602 lines)
│   │   ├── tests/
│   │   │   ├── setup.ts
│   │   │   ├── unit/e3-policy.test.ts                 ← Backoff & classification unit tests
│   │   │   └── integration/
│   │   │       ├── engines.test.ts                    ← E1/E2/E3/E4 integration tests
│   │   │       └── acceptance.test.ts                 ← End-to-end fault tolerance tests
│   │   ├── vitest.config.ts                           ← Sequential execution (concurrent: false)
│   │   └── package.json
│   ├── worker/
│   │   └── src/
│   │       ├── worker.ts                              ← Worker lifecycle, polling, lease renewal (360 lines)
│   │       └── handlers/task-handlers.ts              ← 5 task handlers (218 lines)
│   └── web/
│       ├── vite.config.ts                             ← Port 5173 + /api proxy -> http://localhost:3001
│       └── src/
│           ├── App.tsx                                ← Shell layout + 7 React Router routes
│           ├── services/api.ts                        ← Fetch wrappers (GET/POST/DELETE)
│           ├── hooks/usePolling.ts                    ← Generic 2000ms polling React hook
│           ├── components/                            ← MetricCard, Sidebar, StatusBadge
│           └── pages/                                 ← Overview, Queue, Workers, Tasks, Recovery, Events, Demo
├── packages/shared/src/
│   ├── index.ts
│   ├── types/index.ts                                 ← Shared contracts (289 lines)
│   └── client/producer.ts                             ← TaskProducerClient SDK (116 lines)
├── prisma/schema.prisma                               ← 16 tables, 11 enums (425 lines)
├── scripts/
│   ├── demo.ts                                        ← 5-scenario live verification script (354 lines)
│   └── producer-demo.ts
├── failure_recovery_engine/                           ← Phase-1 Python E3 prototype
├── interfaces/ & mocks/ & tests/                      ← Phase-1 Python engine contracts & pytest suites
├── docker-compose.yml                                 ← Postgres 16-alpine on port 5433
├── .env / .env.example                                ← Runtime environment defaults
├── start-system.bat / run-demo.bat / run-tests.bat    ← Windows execution scripts
└── SYSTEM_README.md / ENGINE_3_README.md              ← Module documentation
```

---

## 5. Exact Runtime Configuration (`.env` & `apps/api/src/config/index.ts`)

| Variable | Value in `.env` / Code Default | Meaning |
|----------|--------------------------------|---------|
| `DATABASE_URL` | `postgresql://jobqueue:jobqueue_secret@localhost:5433/distributed_jobs` | PostgreSQL connection string |
| `API_PORT` / `API_HOST` | `3001` / `0.0.0.0` | Fastify bind port & host |
| `CORS_ORIGIN` | `http://localhost:5173` | Allowed frontend origin |
| `DEMO_MODE` | `true` | Enables `/api/demo/submit-task` & `/simulate-failure` |
| `DISPATCH_INTERVAL_MS` | `1000` | E1 `dispatchNext()` interval |
| `LEASE_TIMEOUT_MS` | `30000` | Task assignment lease duration (30s); lease check runs every `30000 / 3 = 10000ms` |
| `LEASE_RENEWAL_INTERVAL_MS` | `5000` | Worker lease renewal timer during execution |
| `WORKER_CONCURRENCY` | `3` | Default max active tasks per worker (`1..20` via Zod) |
| `HEARTBEAT_INTERVAL_MS` | `3000` | Worker `POST /heartbeat` interval |
| `WORKER_MONITOR_INTERVAL_MS` | `2000` | E2 `_checkHeartbeats()` background scan interval |
| `HEARTBEAT_TIMEOUT_MS` | `10000` | Worker marked `UNAVAILABLE` if `lastHeartbeatAt < now - 10000ms` |
| `MAX_ATTEMPTS` | `3` | Maximum execution attempts before terminal failure |
| `INITIAL_BACKOFF_MS` | `1000` | Base delay for E3 backoff |
| `BACKOFF_MULTIPLIER` | `2` | Exponential multiplier |
| `MAX_BACKOFF_MS` | `30000` | Maximum backoff cap (30s) |
| `ENABLE_JITTER` | unset (`false` by default) | Set `ENABLE_JITTER=true` to apply `±10%` random jitter in E3 |

---

## 6. System Bootstrap & Logging Internals

### `apps/api/src/server.ts` (`bootstrap()`)
1. Loads `.env` from root/parent paths via `dotenv.config(...)`.
2. Awaits `connectDatabase()` (`prisma.$connect()`).
3. Initializes engines in **strict dependency order**:
   - **E4** (`e4Engine`) — stateless authoritative store; ready first.
   - **E2** (`e2Engine.startMonitor()`) — starts 2s heartbeat monitor and registers callback `e2Engine.onWorkerUnavailable(async (event) => await e3Engine.handleWorkerUnavailable(event))`.
   - **E1** (`e1Engine.startDispatcher()`) — starts 1s dispatch timer and 10s lease-expiry scanner.
   - **E3** (`e3Engine.resumePendingRecoveries()` + `e3Engine.startOutboxProcessor()`) — reconciles interrupted recoveries from prior runs, then polls `outbox_events` every 2s.
4. Registers Fastify CORS, all routes (`registerRoutes(fastify)`), global error handler, and starts listening on `0.0.0.0:3001`.
5. Registers `SIGINT`/`SIGTERM` handlers to stop E1 dispatcher, E2 monitor, and close Fastify cleanly.

### Database Singleton & Engine Loggers
- [database/prisma.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/src/database/prisma.ts): Stores `PrismaClient` on `global.__prisma` so hot reloads share one connection pool; logs `warn` + `error` in development.
- [database/logger.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/src/database/logger.ts): Creates a Pino `rootLogger` formatted with `[{engine}] {msg}` and exposes child loggers `loggers.system`, `e1`, `e2`, `e3`, `e4`, `api`, `outbox`.

---

## 7. Detailed Code Walkthrough (Engine by Engine)

### A. Engine 1 — `E1JobQueueEngine` (`apps/api/src/engines/e1-job-queue/engine.ts`)
- **Owner:** Mansi D | **Singleton:** `e1Engine`
- **`submitTask(request)` (lines 37–110):**
  1. Generates/uses `idempotencyKey` and `correlationId` (`corr-<uuid>`).
  2. Queries `prisma.taskSubmissionIdempotency.findUnique`; if found, returns existing `task_id` (`outcome: 'duplicate'`).
  3. Validates `task_type` is one of `['ADDITION', 'TEXT_PROCESSING', 'DATA_PROCESSING', 'FAIL_ONCE', 'ALWAYS_FAIL']`.
  4. Runs `prisma.$transaction` to insert into `task_submission_idempotency` and `queue_jobs` (`status: 'WAITING'`, `attemptNumber: 1`, `availableAt = now + delay_ms`).
  5. Calls `e4Engine.registerTask(...)` to create the authoritative `tasks` record.
- **`dispatchNext()` & `_tryDispatchToWorker(workerId)` (lines 116–234):**
  - *Crucial architecture detail:* Dispatch is **server-driven** every `1000ms` via `dispatchTimer`. E1 queries `e2Engine.getAvailableWorkers()` and tries each available worker.
  - Calls `e2Engine.tryAcquireWorker(workerId, assignmentId)` **before** claiming a job so capacity is locked first.
  - Inside `prisma.$transaction`, executes PostgreSQL row lock:
    ```sql
    SELECT id, "task_id", "task_type", payload, priority, "attempt_number",
           "idempotency_key", "correlation_id", "available_at"
    FROM queue_jobs
    WHERE status = 'WAITING'
      AND available_at <= NOW()
    ORDER BY priority ASC, available_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
    ```
    *Note:* `ORDER BY priority ASC` treats `1` as highest priority and `10` as lowest (`5` default). `SKIP LOCKED` ensures concurrent dispatch transactions never block or claim the same row.
  - Creates `task_assignments` (`status: 'DISPATCHED'`, `leaseExpiresAt = now + 30000ms`), `worker_deliveries` (`status: 'PENDING'`), and updates `queue_jobs` to `DISPATCHED` with `claimedAt` / `claimedBy`.
  - If the queue is empty or any error happens, calls `e2Engine.releaseWorker(workerId, assignmentId)`.
- **Worker Pull & Lease Methods:**
  - `getActiveTasksForWorker(workerId)` (lines 240–259): Returns assignments with `status IN ('ASSIGNED', 'DISPATCHED', 'ACKNOWLEDGED', 'RUNNING')`.
  - `getAssignmentWithTask(assignmentId)` (lines 264–293): Joins `queueJob` to supply `task_type` and `payload` to the worker.
  - `acknowledgeAssignment(assignmentId, workerId)` (lines 299–328): Idempotent (`acknowledgedAt !== null` returns `true`); atomically sets `TaskAssignment` & `WorkerDelivery` to `ACKNOWLEDGED`.
  - `renewLease(assignmentId, workerId)` (lines 333–352): Extends `leaseExpiresAt` by `30000ms` only if status is `ACKNOWLEDGED` or `RUNNING`.
  - `completeAssignment` (lines 357–383) & `failAssignment` (lines 388–414): Atomically set `TaskAssignment`, `QueueJob`, and `WorkerDelivery` to `COMPLETED` or `FAILED`, then release the E2 worker slot.
- **Recovery Integration & Lease Scanner:**
  - `requeueTask(request)` (lines 420–509): Idempotent via `requeue_requests.idempotency_key`; verifies task in E4; creates `RequeueRequest` + new `QueueJob` (`WAITING`, `attemptNumber`, delayed `availableAt`) inside `$transaction`. *(Code review note: line 474 sets `payload: task.task_type as any` rather than reloading `Task.payload`.)*
  - `checkExpiredLeases()` (lines 579–639): Runs every `10s`; finds `DISPATCHED | ACKNOWLEDGED | RUNNING` assignments with `leaseExpiresAt < now`; marks assignment `EXPIRED`, `QueueJob` `FAILED`, delivery `EXPIRED`; inserts an `OutboxEvent` (`task.attempt_failed`, `LEASE_EXPIRED`, `retryable: true`) for E3; releases worker slot in E2.

---

### B. Engine 2 — `E2WorkerCoordinationEngine` (`apps/api/src/engines/e2-worker-coordination/engine.ts`)
- **Owner:** Shravya A | **Singleton:** `e2Engine`
- **`registerWorker` (lines 41–81):** Upserts `workers` row (`status: 'AVAILABLE'`, `currentAssignments: 0`, `lastHeartbeatAt: now`) and logs `worker.registered` in `worker_events`.
- **`receiveHeartbeat(worker_id)` (lines 87–127):** Returns `{ accepted: false }` if unknown; otherwise counts `ACTIVE` rows in `worker_reservations`, computes `AVAILABLE` vs `BUSY`, updates `lastHeartbeatAt = now`, and clears `disconnectedAt`.
- **`tryAcquireWorker(worker_id, assignment_id)` (lines 162–223):**
  - Opens `prisma.$transaction` and runs `SELECT id, status, concurrency_limit, current_assignments FROM workers WHERE id = ${worker_id} AND status = 'AVAILABLE' FOR UPDATE` to serialize slot allocation.
  - Checks `activeCount >= concurrency_limit`; if full, updates worker to `BUSY` and returns `false`.
  - Otherwise creates `WorkerReservation` (`ACTIVE`) and updates `currentAssignments` + `status` (`BUSY` when `newCount >= concurrency_limit`).
- **`releaseWorker(worker_id, assignment_id)` (lines 228–267):** Idempotent (`status !== 'ACTIVE'` exits early); marks reservation `RELEASED` and decrements `currentAssignments`, preserving `UNAVAILABLE`/`DISCONNECTED` status if the worker failed.
- **`_checkHeartbeats()` & `_markWorkerUnavailable(...)` (lines 344–448):**
  - Runs every `2000ms`; finds `AVAILABLE` or `BUSY` workers with `lastHeartbeatAt < now - 10000ms`.
  - Uses in-memory `processingWorkerIds: Set<string>` to prevent overlapping timer runs from double-emitting.
  - Inside `$transaction`, updates worker to `UNAVAILABLE` and inserts `worker.unavailable` into `worker_events` (`publishedToE3: false`).
  - Invokes all `unavailableHandlers` (wired to E3 in `server.ts`), then updates `publishedToE3: true`.
- **`simulateWorkerFailure(worker_id)` (lines 305–313):** Guarded by `config.api.demoMode`; calls `_markWorkerUnavailable(worker_id, 'SIMULATED_FAILURE')`.

---

### C. Engine 3 — `E3FailureRecoveryEngine` (`apps/api/src/engines/e3-failure-recovery/engine.ts`)
- **Owner:** Adarsh W | **Singleton:** `e3Engine`
- **Classification Sets (lines 38–52):**
  - `NON_RETRYABLE_CODES`: `INVALID_INPUT`, `VALIDATION_ERROR`, `UNSUPPORTED_OPERATION`, `AUTHORIZATION_FAILED`
  - `RETRYABLE_CODES`: `EXECUTION_TIMEOUT`, `WORKER_CRASH`, `NETWORK_ERROR`, `LEASE_EXPIRED`, `CONNECTION_RESET`
- **`handleTaskFailure(event)` (lines 59–285) — Complete Flow:**
  1. **Event Dedup:** `_checkEventDuplicate(event.event_id)` checks `recovery_event_inbox`; returns `DUPLICATE_EVENT` if present.
  2. **Attempt Idempotency:** Queries `recovery_records` for `(taskId, failedAttempt)` in state `COMMITTED | PROCESSING`; returns cached result if found.
  3. **Create Pending Audit Row + Mark Inbox:** Inserts `RecoveryRecord` (`state: 'PENDING'`, unique `eventId` and `idempotencyKey`) and marks `recovery_event_inbox.processed = true`.
  4. **E4 Authoritative Pre-Flight Check:** Calls `e4Engine.getTaskStatus(event.task_id)`.
     - Missing → commits `SKIPPED_INELIGIBLE`.
     - `COMPLETED` → commits `ALREADY_COMPLETED` (solves Lost ACK race!).
  5. **Record Attempt Failure in E4:** Calls `e4Engine.recordTaskFailure(...)` if `event.assignment_id` exists (swallows duplicate attempt error safely).
  6. **Evaluate Retry Policy (`_evaluateRetry`, lines 349–407):**
     - Non-retryable if `failure.retryable === false` or `NON_RETRYABLE_CODES.has(failure.code)`.
     - Exhausted if `failedAttempt + 1 > config.recovery.maxAttempts` (`3`).
     - Backoff formula:
       $$\text{exponent} = \text{failedAttempt} - 1$$
       $$\text{cappedDelay} = \min\!\left(\text{initialBackoffMs} \times \text{backoffMultiplier}^{\text{exponent}},\ \text{maxBackoffMs}\right)$$
       Optional jitter if `ENABLE_JITTER === 'true'`: `cappedDelay * (1 + (Math.random() * 2 - 1) * 0.1)`.
       With defaults (`1000ms`, `×2`, max `30000ms`, maxAttempts `3`): Failed attempt `1` → retry attempt `2` in `1000ms`; failed attempt `2` → retry attempt `3` in `2000ms`; failed attempt `3` → `TERMINAL_FAILURE`.
  7. **Execute Outcome Branch:**
     - **If Terminal (`!shouldRetry`):** Calls `e4Engine.updateTaskStatus({ task_id, status: 'FAILED', failure_reason })` → `_commitRecovery(..., 'TERMINAL_FAILURE')`.
     - **If Retry (`shouldRetry`):** Calls `e1Engine.requeueTask(...)` with key `requeue-${task_id}-${nextAttempt}-${recoveryId}` → calls `e4Engine.updateTaskStatus({ task_id, status: 'WAITING', next_attempt })` → `_commitRecovery(..., 'REQUEUED')`.
     - `_commitRecovery()` (lines 560–592) updates `recovery_records` to `COMMITTED` and appends an immutable row to `recovery_history`.
  8. **Error Boundary:** On exception, marks `RecoveryRecord.state = 'FAILED'`, saves `lastError`, returns `RECOVERY_ERROR`.
- **`handleWorkerUnavailable(event)` (lines 291–344):** Deduplicates event in `recovery_event_inbox`, queries `e1Engine.getActiveTasksForWorker(event.worker_id)`, synthesizes a `WORKER_CRASH` `task.attempt_failed` event per active task, and runs `handleTaskFailure(...)` for each.
- **`resumePendingRecoveries()` (lines 412–444):** Runs at API startup; checks any `PENDING`/`PROCESSING` recovery rows against E4 (`ALREADY_COMPLETED` / `SKIPPED_INELIGIBLE` or marks orphaned as `FAILED` for review).
- **`processOutboxEvents()` & `startOutboxProcessor()` (lines 611–656):** Polls `outbox_events` every `2000ms` (`take: 10`, `status: 'PENDING'`, `eventType: 'task.attempt_failed'`), increments `attempts`, calls `handleTaskFailure()`, and marks `PUBLISHED` (or `FAILED` if `attempts >= 3`).

---

### D. Engine 4 — `E4ResultStatusEngine` (`apps/api/src/engines/e4-result-status/engine.ts`)
- **Owner:** Tanmayee K | **Singleton:** `e4Engine`
- **`registerTask(params)` (lines 28–66):** Checks `prisma.task.findUnique`; creates `Task` (`WAITING`, `currentAttempt: 1`) if not present.
- **`recordTaskStarted(params)` (lines 72–141):**
  - Event dedup key: `task-started-${task_id}-${attempt_number}-${assignment_id}` in `processed_events`.
  - Guard: ignores if `task.status === 'COMPLETED' || 'FAILED'`.
  - `$transaction`: upserts `TaskAttempt` (`uq_attempt_task_number`), updates `Task` (`RUNNING`, `workerId`, `assignmentId`, `currentAttempt`), creates `ProcessedEvent`.
- **`recordTaskCompleted(params)` (lines 148–239):**
  - Event dedup key: `task-completed-${task_id}-${attempt_number}-${assignment_id}`.
  - Monotonic Guard: ignores stale completions if `task.status === 'COMPLETED'`.
  - `$transaction`: updates `TaskAttempt` (`COMPLETED`, `durationMs`, `resultSnapshot`), upserts `TaskResult` (`task_id` is `@unique`), updates `Task` (`COMPLETED`, `completedAt`), creates `ProcessedEvent`.
- **`recordTaskFailure(params)` (lines 245–299):**
  - Event dedup key: `task-failed-${task_id}-${attempt_number}-${assignment_id}`.
  - Ignores if `task.status === 'COMPLETED'`.
  - Updates `TaskAttempt` to `FAILED` with `failureCode`/`failureMessage`, **explicitly leaving `Task.status` untouched** so E3 decides retry vs terminal failure.
- **`updateTaskStatus(params)` (lines 307–342):** Called by E3 (`WAITING` clears `workerId`/`assignmentId` and updates `currentAttempt`; `FAILED` sets `failedAt`). Guard refuses to downgrade `COMPLETED` → `FAILED`.

---

### E. Worker Process & Handlers (`apps/worker/src/worker.ts` & `handlers/task-handlers.ts`)
- **`main()` (`worker.ts`, lines 283–351):**
  - Retries `GET /health` up to `20` times (`2000ms` delay).
  - Calls `POST /api/workers/register` with `WORKER_ID`, `WORKER_NAME`, `WORKER_CONCURRENCY`.
  - Starts `heartbeatTimer` (`3000ms`) and `pollTimer` (`1000ms`).
  - Handles `SIGINT`/`SIGTERM` by clearing timers and calling `DELETE /api/workers/${WORKER_ID}`.
- **`pollForWork()` (lines 257–277):** Skips when `activeAssignments.size >= WORKER_CONCURRENCY`; fetches `GET /api/workers/${WORKER_ID}/tasks` and dispatches non-blocking `processAssignment()` calls concurrently.
- **`processAssignment(assignment)` (lines 125–238):**
  1. Tracks assignment in `activeAssignments` `Map`.
  2. `POST /api/assignments/${assignment_id}/acknowledge`
  3. `GET /api/assignments/${assignment_id}` (retrieves `task_type` & `payload`)
  4. `POST /api/events/task-started`
  5. Starts 5s `leaseTimer` (`POST /api/assignments/${assignment_id}/renew`)
  6. Executes `handlers.execute(taskType, payload, task_id, attempt_number)`
  7. Clears `leaseTimer`; on success posts `/api/events/task-completed`; on error extracts `^[A-Z_]+:` failure code (`extractFailureCode`, defaults to `EXECUTION_ERROR`), computes `retryable`, and posts `/api/events/task-failed`.
- **`TaskHandlers` (`task-handlers.ts`, lines 13–214):**
  - `ADDITION`: `sum`, `product`, `max`, `min` on numeric `payload.values` (throws `INVALID_INPUT` if non-array); simulates `100–500ms`.
  - `TEXT_PROCESSING`: `uppercase`, `lowercase`, `reverse`, `word_count`, `capitalize` on `payload.text`; simulates `50–250ms`.
  - `DATA_PROCESSING`: `filter` (`even`/`odd`), `sort`, `stats` (`count`, `sum`, `mean`, `min`, `max`, `median`), `transform` (`* 2`) on numeric `payload.data`; simulates `200–1000ms`.
  - `FAIL_ONCE`: throws `EXECUTION_TIMEOUT` while `attemptNumber <= (payload.fail_on_attempt ?? 1)`, succeeds on subsequent retries.
  - `ALWAYS_FAIL`: always throws `${error_code ?? 'SIMULATED_ERROR'}` to demonstrate retry exhaustion.

---

### F. Frontend Dashboard & Producer SDK
- **Producer SDK (`packages/shared/src/client/producer.ts`):** `TaskProducerClient` wraps `fetch` with `AbortController` timeouts (`10000ms` default), exposing `submitTask()`, `getTaskStatus()`, `getTaskAttempts()`, `getTaskResult()`, and `waitForResult()`.
- **Web Dashboard (`apps/web/src/`):**
  - `vite.config.ts` proxies `/api/*` → `http://localhost:3001`.
  - `App.tsx` renders `Sidebar` + 7 React Router routes: `/` (`OverviewPage`), `/queue` (`QueuePage`), `/workers` (`WorkersPage`), `/tasks` (`TasksPage`), `/recovery` (`RecoveryPage`), `/events` (`EventsPage`), `/demo` (`DemoPage`).
  - `usePolling.ts` polls endpoints every `2000ms` (with `/api/events/stream` SSE also exposed on the API).

---

## 8. Actual API Endpoints & Zod Schemas (`apps/api/src/routes/index.ts`)

| Engine / Group | Method & Path | Details & Validation |
|----------------|---------------|----------------------|
| **Health** | `GET /health` | Returns `{ status: 'healthy', timestamp, engines }` |
| **E1 Queue** | `POST /api/tasks` | Zod `TaskSubmitSchema`: `task_type` enum, `payload` record, `priority` int `1..10` (default `5`), optional `idempotency_key`, `delay_ms` `>=0` → `201` |
| | `GET /api/queue`, `GET /api/queue/stats` | Active `WAITING`/`CLAIMED`/`DISPATCHED` entries & counts |
| | `GET /api/tasks/:taskId/assignments` | Assignments per task |
| | `GET /api/workers/:workerId/tasks` | Unfinished assignments for worker polling |
| | `GET /api/assignments/:assignmentId` | Assignment + `QueueJob` task details (`404` if missing) |
| | `POST /api/assignments/:assignmentId/acknowledge`, `/renew`, `/complete`, `/fail` | Body `{ worker_id }` |
| | `POST /api/internal/dispatch`, `/api/internal/tasks/:taskId/requeue` | Manual dispatch & E3→E1 requeue endpoint |
| **E2 Workers** | `POST /api/workers/register` | Zod `WorkerRegisterSchema`: `worker_id`, `worker_name`, `concurrency_limit` `1..20` (default `3`) → `201` |
| | `POST /api/workers/:workerId/heartbeat` | Returns `404` if unregistered |
| | `GET /api/workers`, `/available`, `/:workerId`, `/:workerId/status` | Worker registry & capacity queries |
| | `DELETE /api/workers/:workerId` | Graceful deregister (`DISCONNECTED`) |
| | `POST /api/workers/:workerId/simulate-failure` | Demo-only fault injection (`403` if `!demoMode`) |
| **E3 Recovery** | `POST /api/events/task-failure`, `/api/events/worker-unavailable` | Zod-validated recovery webhooks |
| | `GET /api/recovery/history`, `GET /api/recovery/:taskId` | Audit history & per-task recovery records |
| **E4 Status** | `GET /api/tasks`, `/:taskId`, `/:taskId/status`, `/:taskId/attempts`, `/:taskId/result` | Task list (optional `?status=`), status, attempts, output |
| | `POST /api/events/task-started`, `/task-completed`, `/task-failed`, `/recovery` | Execution lifecycle webhooks (`task-completed` also triggers `e1Engine.completeAssignment`; `task-failed` triggers `e1Engine.failAssignment` + async `e3Engine.handleTaskFailure`) |
| **Dashboard / Demo** | `GET /api/dashboard/summary`, `/events`, `/recovery`, `GET /api/events/stream` | Combined metrics, merged worker+outbox event feed, 2s SSE stream |
| | `POST /api/demo/submit-task` | Demo-only quick task submitter |

---

## 9. Complete PostgreSQL Schema (16 Models, 11 Enums, `prisma/schema.prisma`)

| Engine | Table (`@@map`) | Key Fields, Constraints & Indexes |
|--------|-----------------|-----------------------------------|
| **E1** | `queue_jobs` (`QueueJob`) | `id` UUID PK, `task_id`, `task_type`, `payload` Json, `priority` (5), `attempt_number` (1), `status` (`WAITING \| CLAIMED \| DISPATCHED \| COMPLETED \| FAILED \| CANCELLED`), `available_at`, `claimed_at`, `claimed_by`. `UNIQUE(task_id, attempt_number)`, `INDEX idx_queue_dispatch(status, available_at, priority)`, `INDEX idx_queue_task_id(task_id)`. |
| **E1** | `task_assignments` (`TaskAssignment`) | `id` UUID PK, `task_id`, `worker_id`, `queue_job_id` FK, `attempt_number`, `status` (`ASSIGNED \| DISPATCHED \| ACKNOWLEDGED \| RUNNING \| COMPLETED \| FAILED \| EXPIRED \| CANCELLED`), `lease_expires_at`, `lease_renewed_at`. `UNIQUE(task_id, attempt_number)`, `INDEX idx_assignment_worker(worker_id, status)`, `INDEX idx_assignment_lease(status, lease_expires_at)`. |
| **E1** | `worker_deliveries` (`WorkerDelivery`) | `id` UUID PK, `assignment_id` FK, `worker_id`, `task_id`, `status` (`PENDING \| ACKNOWLEDGED \| COMPLETED \| FAILED \| EXPIRED`). Indexes on `assignment_id` & `(worker_id, status)`. |
| **E1** | `task_submission_idempotency` | `idempotency_key` PK, `task_id`, `created_at`. |
| **E1** | `requeue_requests` (`RequeueRequest`) | `id` UUID PK, `task_id`, `attempt_number`, `idempotency_key` UNIQUE, `available_at`, `status` (`PENDING \| ACCEPTED \| REJECTED \| DUPLICATE`), `reason`. Index on `task_id`. |
| **E2** | `workers` (`Worker`) | `id` PK, `name`, `status` (`AVAILABLE \| BUSY \| UNAVAILABLE \| DISCONNECTED`), `concurrency_limit` (3), `current_assignments` (0), `last_heartbeat_at`, `disconnected_at`, `metadata`. |
| **E2** | `worker_reservations` | `id` UUID PK, `worker_id` FK, `assignment_id` UNIQUE, `status` (`ACTIVE \| RELEASED \| EXPIRED`), `released_at`. Index `(worker_id, status)`. |
| **E2** | `worker_events` (`WorkerEvent`) | `id` UUID PK, `worker_id` FK, `event_type`, `payload`, `published_to_e3` (false). Indexes `(worker_id)`, `(published_to_e3)`. |
| **E3** | `recovery_records` (`RecoveryRecord`) | `id` UUID PK, `event_id` UNIQUE, `task_id`, `worker_id`, `assignment_id`, `failed_attempt`, `idempotency_key` UNIQUE, `outcome` (`REQUEUED \| TERMINAL_FAILURE \| ALREADY_COMPLETED \| DUPLICATE_EVENT \| RECOVERY_ERROR \| SKIPPED_INELIGIBLE`), `next_attempt`, `delay_ms`, `available_at`, `failure_code`, `retryable`, `state` (`PENDING \| PROCESSING \| COMMITTED \| FAILED`). |
| **E3** | `recovery_event_inbox` | `event_id` PK, `event_type`, `task_id`, `worker_id`, `received_at`, `processed`. Index `(processed)`. |
| **E3** | `recovery_history` (`RecoveryHistory`) | `id` UUID PK, `recovery_id`, `task_id`, `worker_id`, `failed_attempt`, `outcome`, `reason`, `correlation_id`. Index `(task_id)`. |
| **E4** | `tasks` (`Task`) | `id` PK, `task_type`, `payload`, `priority` (5), `status` (`WAITING \| RUNNING \| COMPLETED \| FAILED`), `current_attempt` (1), `worker_id`, `assignment_id`, `submitted_at`, `started_at`, `completed_at`, `failed_at`. Indexes `(status)`, `(correlation_id)`. |
| **E4** | `task_attempts` (`TaskAttempt`) | `id` UUID PK, `task_id` FK, `attempt_number`, `assignment_id`, `worker_id`, `status` (`RUNNING \| COMPLETED \| FAILED`), `duration_ms`, `failure_code`, `failure_message`, `result_snapshot`. `UNIQUE(task_id, attempt_number)`. |
| **E4** | `task_results` (`TaskResult`) | `id` UUID PK, `task_id` UNIQUE FK, `assignment_id`, `worker_id`, `attempt_number`, `output`, `started_at`, `completed_at`, `duration_ms`. |
| **E4** | `processed_events` (`ProcessedEvent`) | `event_id` PK, `task_id` FK, `event_type`, `processed_at`. Index `(task_id)`. |
| **Integration** | `outbox_events` (`OutboxEvent`) | `id` UUID PK, `event_type`, `aggregate_id`, `aggregate_type`, `payload`, `status` (`PENDING \| PROCESSING \| PUBLISHED \| FAILED`), `attempts`, `error`. Index `(status, created_at)`. |

---

## 10. Automated Tests & Demo Verification

### Vitest Suite (`apps/api/vitest.config.ts` runs sequentially with `concurrent: false`)
1. **Unit Tests ([e3-policy.test.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/tests/unit/e3-policy.test.ts)):** Pure DB-free tests verifying exponential backoff (`1s`, `2s`, `4s`, `8s`, `30s` cap), failure classification (`INVALID_INPUT` vs `EXECUTION_TIMEOUT`/`WORKER_CRASH`/`LEASE_EXPIRED`), retry limits, and 1-based attempt numbering.
2. **Engine Integration Tests ([engines.test.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/tests/integration/engines.test.ts)):** Verifies E4 state transitions & stale failure protection, E2 registration/heartbeat/concurrency locking/release, E1 idempotency/delayed tasks/requeue, and E3 duplicate events/already-completed skip/terminal failure/non-retryable failure.
3. **Acceptance Tests ([acceptance.test.ts](file:///C:/Users/adars/OneDrive/Desktop/distributed_job_queue/apps/api/tests/integration/acceptance.test.ts)):** Verifies queued task survival across restart, assignment acknowledgement, full crash→recovery cycle, Lost ACK / duplicate completion protection, and multi-worker concurrency without duplicate claims.
- **Last Verified Result:** `52/52` passing (`24` unit + `23` integration + `5` acceptance).

### Automated Demo (`scripts/demo.ts` via `run-demo.bat`)
1. **Scenario 1:** Happy-path `ADDITION` (`[10, 20, 30, 40, 50]` → `150`).
2. **Scenario 2:** `FAIL_ONCE` transient failure → E3 1s backoff → Attempt 2 `COMPLETED`.
3. **Scenario 3:** Worker heartbeat timeout simulation (`simulate-failure`) → E2 `UNAVAILABLE` → E3 rescues `DATA_PROCESSING` task.
4. **Scenario 4:** `ALWAYS_FAIL` exhausting 3 attempts → terminal `FAILED`.
5. **Scenario 5:** 5 concurrent mixed tasks dispatched across workers simultaneously.

---

## 11. Architecture Trade-offs & Code Review Notes

| Decision | Choice | Why / Alternative Considered |
|----------|--------|------------------------------|
| **Queue Backend** | PostgreSQL `queue_jobs` + `SKIP LOCKED` | ACID durability & single operational dependency vs Redis/BullMQ (faster in-memory, separate failure domain) or RabbitMQ/Kafka. |
| **Worker Model** | Separate OS processes + async event loop (`3` slots) | OS process-boundary fault isolation vs `worker_threads` (shared memory crash risk). |
| **CAP Theorem** | **CP** (Consistency + Partition Tolerance) | Rejects work if Postgres is unreachable rather than risking duplicate task execution. |
| **Event Delivery** | `outbox_events` + `worker_events` + `recovery_event_inbox` | Durable at-least-once delivery paired with DB deduplication prevents dropped or double-processed events. |
| **Honest Code Findings** | Two concrete things to know for Code Review: | 1. In `e1-job-queue/engine.ts` line 474, `requeueTask` writes `payload: task.task_type as any` instead of reading `payload` from the `tasks` row.<br>2. In `.env`, `ENABLE_JITTER` is omitted so jitter defaults to `false` unless `ENABLE_JITTER=true` is explicitly added. |

---

## 12. Quick Runbook & URLs

- **Start full stack (Windows CMD):** `start-system.bat` (starts Postgres, API `:3001`, `worker-001`, `worker-002`, and Vite web UI `:5173`).
- **Reset DB to clean slate:** `npx prisma db push --force-reset`
- **Visual DB Browser:** `npm run db:studio` → `http://localhost:5555`
- **Run all tests / demo:** `run-tests.bat` / `run-demo.bat`
- **URLs:** Dashboard `http://localhost:5173` · API `http://localhost:3001` · Health `http://localhost:3001/health` · SSE Stream `http://localhost:3001/api/events/stream`
