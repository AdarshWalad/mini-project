# Distributed Job Queue & Task Processing System — Complete Files, Functions, API Calls & Workflow

> **One-Stop Reference File** for the full live Node.js/TypeScript/PostgreSQL system (`apps/api`, `apps/worker`, `apps/web`) and standalone Python E3 module (`failure_recovery_engine`).

---

## 1. End-to-End Workflow (Start to Finish)

### Step A — System Boot & Engine Wiring (`apps/api/src/server.ts`)
1. `bootstrap()` connects Prisma to PostgreSQL (`connectDatabase()`).
2. **E2 Monitor starts:** `e2Engine.startMonitor()` checks worker heartbeats every `2000ms` (timeout `10000ms`).
3. **E2 → E3 Event Bridge wired:** `e2Engine.onWorkerUnavailable(...)` calls `e3Engine.handleWorkerUnavailable(event)`.
4. **E1 Dispatcher starts:** `e1Engine.startDispatcher()` runs `dispatchNext()` every `1000ms` and `checkExpiredLeases()` periodically.
5. **E3 Startup Recovery & Outbox:** `e3Engine.resumePendingRecoveries()` reconciles interrupted crashes, and `e3Engine.startOutboxProcessor()` picks up lease-expired events from E1.
6. `registerRoutes(fastify)` exposes all HTTP REST endpoints on `http://localhost:3001`.

---

### Step B — Worker Registration & Heartbeat Loop (`apps/worker/src/worker.ts`)
1. Worker boots and calls **`POST /api/workers/register`** → `e2Engine.registerWorker()` → creates worker in PostgreSQL (`status = AVAILABLE`).
2. Every `3000ms`, worker calls **`POST /api/workers/:workerId/heartbeat`** → `e2Engine.receiveHeartbeat()` → updates `lastHeartbeatAt`.
3. Every `1000ms`, worker calls **`GET /api/workers/:workerId/tasks`** → `e1Engine.getActiveTasksForWorker()`.

---

### Step C — Task Submission & Atomic Dispatch (`E1 → E4 → E2`)
1. Client / Dashboard calls **`POST /api/tasks`** (or **`POST /api/demo/submit-task`**) → `e1Engine.submitTask()`:
   - Inserts into `queue_jobs` (`status = WAITING`) + `task_submission_idempotency`.
   - Calls `e4Engine.registerTask()` → inserts into `tasks` (`status = WAITING`).
2. E1 background loop calls `e1Engine.dispatchNext()` → `e1Engine.dispatchToWorker()` → `_tryDispatchToWorker()`:
   - Calls `e2Engine.getAvailableWorkers()`.
   - Reserves slot via `e2Engine.tryAcquireWorker(workerId, assignmentId)`.
   - Runs PostgreSQL `SELECT ... FROM queue_jobs WHERE status = 'WAITING' AND available_at <= NOW() ORDER BY priority ASC, available_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED`.
   - Creates `TaskAssignment` (`status = DISPATCHED`) and updates `queue_jobs` (`status = DISPATCHED`).

---

### Step D — Worker Polling & Execution (`Worker → E1 → E4`)
1. Worker picks up assignment from **`GET /api/workers/:workerId/tasks`**.
2. Worker acknowledges via **`POST /api/assignments/:assignmentId/acknowledge`** → `e1Engine.acknowledgeAssignment()`.
3. Worker fetches payload via **`GET /api/assignments/:assignmentId`** → `e1Engine.getAssignmentWithTask()`.
4. Worker reports execution start via **`POST /api/events/task-started`** → `e4Engine.recordTaskStarted()` (`status = RUNNING`, records attempt start).
5. Worker executes `handlers.execute(taskType, payload, task_id, attempt_number)` in `apps/worker/src/handlers/task-handlers.ts`.
6. For long tasks, lease renewal timer calls **`POST /api/assignments/:assignmentId/renew`** → `e1Engine.renewLease()`.

---

### Step E — Outcome Paths (Success vs Failure vs Worker Crash)

#### Path 1: Success
1. Worker calls **`POST /api/events/task-completed`**:
   - `e4Engine.recordTaskCompleted()` → marks task `COMPLETED`, saves result in `task_results`.
   - `e1Engine.completeAssignment()` → marks assignment `COMPLETED` and calls `e2Engine.releaseWorker()` to free worker capacity.
2. Client retrieves final output via **`GET /api/tasks/:taskId/result`** → `e4Engine.getTaskResult()`.

#### Path 2: Task Attempt Failure
1. Worker calls **`POST /api/events/task-failed`**:
   - `e4Engine.recordTaskFailure()` → logs failed attempt in `task_attempts`.
   - `e1Engine.failAssignment()` → marks assignment `FAILED` and calls `e2Engine.releaseWorker()`.
   - Triggers **`e3Engine.handleTaskFailure(e3Event)`**.

#### Path 3: Worker Crash / Heartbeat Timeout
1. `e2Engine._checkHeartbeats()` (or **`POST /api/workers/:workerId/simulate-failure`** → `e2Engine.simulateWorkerFailure()`) calls `e2Engine._markWorkerUnavailable()`.
2. E2 sets worker `UNAVAILABLE` and invokes **`e3Engine.handleWorkerUnavailable(event)`**.
3. E3 queries `e1Engine.getActiveTasksForWorker(worker_id)`, synthesizes `WORKER_CRASH` (`task.attempt_failed`) for each orphaned task, and calls **`e3Engine.handleTaskFailure()`**.

---

### Step F — E3 Failure Recovery Pipeline (`apps/api/src/engines/e3-failure-recovery/engine.ts`)
Inside **`e3Engine.handleTaskFailure(event)`**:
1. **Event Deduplication:** `_checkEventDuplicate()` prevents duplicate `event_id` processing.
2. **Idempotency Check:** Checks `prisma.recoveryRecord.findFirst()` for `task_id + attempt_number`.
3. **Create Pending Audit Row:** Creates `RecoveryRecord` (`state = PENDING`).
4. **Race Condition Guard:** Calls `e4Engine.getTaskStatus(task_id)` — if already `COMPLETED`, commits `ALREADY_COMPLETED` and stops.
5. **Log Attempt Failure:** Calls `e4Engine.recordTaskFailure()` if not yet recorded.
6. **Evaluate Policy & Backoff:** `_evaluateRetry()` checks retryability (`NON_RETRYABLE_CODES` vs `RETRYABLE_CODES`) and `maxAttempts = 3`, computing exponential backoff (`1s → 2s → 4s`, capped at `30s`).
7. **Branch Decision:**
   - **If Retryable (`shouldRetry = true`):**
     1. Calls **`e1Engine.requeueTask()`** with `idempotency_key` and `available_at` (`status = WAITING` in `queue_jobs`).
     2. Calls **`e4Engine.updateTaskStatus({ status: 'WAITING', next_attempt })`**.
     3. Calls `_commitRecovery(recoveryId, 'REQUEUED', ...)`.
     4. E1's `dispatchNext()` picks the task back up once `available_at` is reached!
   - **If Exhausted or Non-Retryable (`shouldRetry = false`):**
     1. Calls **`e4Engine.updateTaskStatus({ status: 'FAILED', failure_reason })`**.
     2. Calls `_commitRecovery(recoveryId, 'TERMINAL_FAILURE', ...)`.

---

## 2. Complete File Inventory

| Component | File Path | Purpose |
| :--- | :--- | :--- |
| **API Bootstrap** | `apps/api/src/server.ts` | Boots PostgreSQL, wires E1–E4 loops, starts Fastify on `:3001` |
| **API Routes** | `apps/api/src/routes/index.ts` | All REST & SSE endpoints (`/api/tasks`, `/api/workers`, `/api/events`, `/api/recovery`, `/api/dashboard`) |
| **Config** | `apps/api/src/config/index.ts` | Port, retry limits, backoff timings, heartbeat/lease timeouts |
| **DB / Logger** | `apps/api/src/database/prisma.ts`, `logger.ts` | Prisma client & Pino structured logger |
| **Engine 1 (Queue)** | `apps/api/src/engines/e1-job-queue/engine.ts` | `E1JobQueueEngine`: submission, `SKIP LOCKED` dispatch, lease check, requeue |
| **Engine 2 (Workers)** | `apps/api/src/engines/e2-worker-coordination/engine.ts` | `E2WorkerCoordinationEngine`: registration, heartbeats, capacity locks, crash detection |
| **Engine 3 (Recovery)** | `apps/api/src/engines/e3-failure-recovery/engine.ts` | `E3FailureRecoveryEngine`: retry policy, backoff, dedup, requeue & status orchestration |
| **Engine 4 (Status)** | `apps/api/src/engines/e4-result-status/engine.ts` | `E4ResultStatusEngine`: monotonic FSM (`WAITING`/`RUNNING`/`COMPLETED`/`FAILED`), attempts & results |
| **Worker Process** | `apps/worker/src/worker.ts` | Polls E1, acks assignments, sends heartbeats, renews leases, reports results/failures |
| **Task Handlers** | `apps/worker/src/handlers/task-handlers.ts` | Executes `ADDITION`, `TEXT_PROCESSING`, `DATA_PROCESSING`, `FAIL_ONCE`, `ALWAYS_FAIL` |
| **DB Schema** | `prisma/schema.prisma`, `prisma/init.sql` | PostgreSQL tables (`queue_jobs`, `tasks`, `task_attempts`, `task_results`, `workers`, `recovery_records`, etc.) |
| **Frontend App** | `apps/web/src/App.tsx`, `services/api.ts` | React dashboard shell + `api` fetch client (`http://localhost:5173`) |
| **Frontend Pages** | `apps/web/src/pages/*.tsx` | `OverviewPage`, `QueuePage`, `WorkersPage`, `TasksPage`, `RecoveryPage`, `EventsPage`, `DemoPage` |
| **Demo & Tests (TS)** | `scripts/demo.ts`, `apps/api/tests/**/*.test.ts` | End-to-end TypeScript demo & Vitest unit/integration tests |
| **Standalone E3 (Py)** | `failure_recovery_engine/{engine,policy,store,models,service,clock,config,metrics}.py` | Standalone Python E3 implementation + FastAPI service + 19 pytest scenarios (`tests/`, `demo.py`) |

---

## 3. Complete HTTP API Endpoint Map (`apps/api/src/routes/index.ts`)

| Engine | Method & Endpoint | Handler Function Called | Purpose |
| :--- | :--- | :--- | :--- |
| **System** | `GET /health` | Inline route | Health status of E1–E4 |
| **E1** | `POST /api/tasks` | `e1Engine.submitTask()` | Submit a task & enqueue (`WAITING`) |
| **E1** | `GET /api/queue` | `e1Engine.getQueue()` | View queued jobs |
| **E1** | `GET /api/queue/stats` | `e1Engine.getQueueStats()` | Queue depth, waiting, claimed, dispatched, delayed counts |
| **E1** | `GET /api/tasks/:taskId/assignments` | `e1Engine.getTaskAssignments()` | Assignments history for a task |
| **E1** | `GET /api/workers/:workerId/tasks` | `e1Engine.getActiveTasksForWorker()` | Worker polls assigned tasks |
| **E1** | `GET /api/assignments/:assignmentId` | `e1Engine.getAssignmentWithTask()` | Worker fetches task payload |
| **E1** | `POST /api/assignments/:assignmentId/acknowledge` | `e1Engine.acknowledgeAssignment()` | Worker acknowledges receipt |
| **E1** | `POST /api/assignments/:assignmentId/renew` | `e1Engine.renewLease()` | Extend assignment lease |
| **E1** | `POST /api/assignments/:assignmentId/complete` | `e1Engine.completeAssignment()` | Complete assignment & free worker |
| **E1** | `POST /api/assignments/:assignmentId/fail` | `e1Engine.failAssignment()` | Fail assignment & free worker |
| **E1** | `POST /api/internal/dispatch` | `e1Engine.dispatchNext()` | Trigger dispatch manually |
| **E1** | `POST /api/internal/tasks/:taskId/requeue` | `e1Engine.requeueTask()` | Internal re-queue endpoint |
| **E2** | `POST /api/workers/register` | `e2Engine.registerWorker()` | Register worker & concurrency limit |
| **E2** | `POST /api/workers/:workerId/heartbeat` | `e2Engine.receiveHeartbeat()` | Update worker liveness timestamp |
| **E2** | `GET /api/workers` | `e2Engine.getAllWorkers()` | List all workers |
| **E2** | `GET /api/workers/available` | `e2Engine.getAvailableWorkers()` | List `AVAILABLE` workers |
| **E2** | `GET /api/workers/:workerId` | `e2Engine.getWorkerStatus()` | Get worker details |
| **E2** | `GET /api/workers/:workerId/status` | `e2Engine.getWorkerStatus()` | Get worker status shorthand |
| **E2** | `DELETE /api/workers/:workerId` | `e2Engine.deregisterWorker()` | Graceful worker disconnect |
| **E2** | `POST /api/workers/:workerId/simulate-failure` | `e2Engine.simulateWorkerFailure()` | Demo: simulate worker crash |
| **E3** | `POST /api/events/task-failure` | `e3Engine.handleTaskFailure()` | Direct `task.attempt_failed` event webhook |
| **E3** | `POST /api/events/worker-unavailable` | `e3Engine.handleWorkerUnavailable()` | Direct `worker.unavailable` event webhook |
| **E3** | `GET /api/recovery/history` | `e3Engine.getRecoveryHistory()` | Full recovery audit log |
| **E3** | `GET /api/recovery/:taskId` | `e3Engine.getTaskRecovery()` | Recovery history for one task |
| **E4** | `GET /api/tasks` | `e4Engine.getAllTasks()` | List tasks (optional `?status=`) |
| **E4** | `GET /api/tasks/:taskId` | `e4Engine.getTaskStatus()` | Authoritative task state |
| **E4** | `GET /api/tasks/:taskId/status` | `e4Engine.getTaskStatus()` | Shorthand status |
| **E4** | `GET /api/tasks/:taskId/attempts` | `e4Engine.getTaskAttemptHistory()` | Chronological attempt history |
| **E4** | `GET /api/tasks/:taskId/result` | `e4Engine.getTaskResult()` | Final output result |
| **E4** | `POST /api/events/task-started` | `e4Engine.recordTaskStarted()` | Worker started execution |
| **E4** | `POST /api/events/task-completed` | `e4Engine.recordTaskCompleted()` + `e1Engine.completeAssignment()` | Worker completed execution |
| **E4** | `POST /api/events/task-failed` | `e4Engine.recordTaskFailure()` + `e1Engine.failAssignment()` + `e3Engine.handleTaskFailure()` | Worker failed execution → triggers E3 |
| **E4** | `POST /api/events/recovery` | `e4Engine.updateTaskStatus()` | Update overall status from recovery |
| **UI** | `GET /api/dashboard/summary`, `/events`, `/recovery`, `/stream` | Aggregates E1–E4 stats & SSE live stream | Used by React Dashboard |
| **Demo** | `POST /api/demo/submit-task` | `e1Engine.submitTask()` | Quick task preset submission from UI |

---

## 4. Complete Function Reference by Engine

### Engine 1 (`E1JobQueueEngine` — `apps/api/src/engines/e1-job-queue/engine.ts`)
- `submitTask(request)` — idempotent insert into `queue_jobs` + calls `e4Engine.registerTask()`
- `dispatchNext()` / `dispatchToWorker(workerId)` / `_tryDispatchToWorker(workerId)` — acquires worker slot in E2, runs `FOR UPDATE SKIP LOCKED` claim, creates assignment
- `getActiveTasksForWorker(workerId)` — returns active/dispatched tasks assigned to a worker
- `getAssignmentWithTask(assignmentId)` — returns assignment + task payload
- `acknowledgeAssignment(assignmentId, workerId)` — marks worker delivery acknowledged
- `renewLease(assignmentId, workerId)` — extends `leaseExpiresAt`
- `completeAssignment(assignmentId, workerId)` — marks assignment `COMPLETED` + calls `e2Engine.releaseWorker()`
- `failAssignment(assignmentId, workerId)` — marks assignment `FAILED` + calls `e2Engine.releaseWorker()`
- `requeueTask(request)` — idempotently re-inserts/resets job to `WAITING` with backoff `availableAt`
- `checkExpiredLeases()` — finds expired leases and emits `LEASE_EXPIRED` failure events to E3 outbox
- `getQueue()` / `getQueueStats()` / `getTaskAssignments(taskId)` / `startDispatcher()` / `stopDispatcher()`

### Engine 2 (`E2WorkerCoordinationEngine` — `apps/api/src/engines/e2-worker-coordination/engine.ts`)
- `registerWorker(params)` — creates or resets worker (`AVAILABLE`)
- `receiveHeartbeat(worker_id)` — updates `lastHeartbeatAt`
- `getAvailableWorkers()` / `isWorkerAvailable(worker_id)` / `getWorkerStatus(worker_id)` / `getAllWorkers()` / `getWorkersByStatus(status)`
- `tryAcquireWorker(worker_id, assignment_id)` — atomically reserves concurrency slot (`AVAILABLE` → `BUSY` if full)
- `releaseWorker(worker_id, assignment_id)` — releases reservation and restores `AVAILABLE`
- `deregisterWorker(worker_id)` — marks `DISCONNECTED`
- `simulateWorkerFailure(worker_id)` — demo trigger calling `_markWorkerUnavailable()`
- `startMonitor()` / `stopMonitor()` / `_checkHeartbeats()` / `_markWorkerUnavailable()` / `onWorkerUnavailable(handler)` — detects heartbeat timeouts and notifies E3
- `getWorkerStats()`

### Engine 3 (`E3FailureRecoveryEngine` — `apps/api/src/engines/e3-failure-recovery/engine.ts`)
- `handleTaskFailure(event)` — full 8-step recovery pipeline: event dedup → recovery idempotency → E4 race guard → record attempt → `_evaluateRetry()` → `e1Engine.requeueTask()` or terminal `FAILED` → `e4Engine.updateTaskStatus()` → `_commitRecovery()`
- `handleWorkerUnavailable(event)` — queries `e1Engine.getActiveTasksForWorker()`, skips `COMPLETED`/`FAILED`, triggers `handleTaskFailure()` for orphaned tasks
- `resumePendingRecoveries()` — startup crash recovery for any `PENDING` records
- `processOutboxEvents()` / `startOutboxProcessor()` — processes E1 lease-expiration outbox events
- `getRecoveryHistory()` / `getTaskRecovery(taskId)` / `getRecoveryStats()`
- Private helpers: `_evaluateRetry()`, `_checkEventDuplicate()`, `_markEventProcessed()`, `_commitRecovery()`

### Engine 4 (`E4ResultStatusEngine` — `apps/api/src/engines/e4-result-status/engine.ts`)
- `registerTask(params)` — creates authoritative task row (`WAITING`)
- `recordTaskStarted(params)` — transitions to `RUNNING`, creates `TaskAttempt`
- `recordTaskCompleted(params)` — transitions to `COMPLETED`, stores `TaskResult`
- `recordTaskFailure(params)` — records failure details on `TaskAttempt`
- `updateTaskStatus(params)` — updates overall task status (`WAITING` after requeue, or `FAILED` when terminal)
- `getTaskStatus(task_id)` / `getTaskAttemptHistory(task_id)` / `getTaskResult(task_id)` / `getAllTasks()` / `getTaskStats()`

### Worker (`apps/worker/src/worker.ts` & `apps/worker/src/handlers/task-handlers.ts`)
- `register()` → `sendHeartbeat()` → `pollForWork()` → `processAssignment(assignment)` → `handlers.execute()` → `clearLeaseTimer()` / `extractFailureCode()`
