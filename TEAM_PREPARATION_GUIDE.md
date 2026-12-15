# 🚀 Distributed Job Queue & Task Processing System
## Team 11 — Comprehensive Preparation Guide

> **KLE Technological University** | Course: 25ECAC214 | Guide: Ms. Pooja Shettar
> Team: Mansi D (E1) · Shravya A (E2) · Adarsh W (E3) · Tanmayee K (E4)

---

> [!IMPORTANT]
> Each teammate should read the **Shared Sections** first, then jump to their own engine section. Engine 3 (Adarsh W) is the **recovery orchestrator** that ties all engines together — read it even if you own another engine, to understand the full flow.

---

## 📑 Table of Contents

1. [System Overview & Architecture](#1-system-overview--architecture)
2. [Full Tech Stack](#2-full-tech-stack)
3. [Directory Structure](#3-directory-structure)
4. [Queueing Mechanism & Scheduling](#4-queueing-mechanism--scheduling)
5. [Thread & Concurrency Model](#5-thread--concurrency-model)
6. [Parallel vs Sequential Decision](#6-parallel-vs-sequential-decision)
7. [Task Types & Wire Formats](#7-task-types--wire-formats)
8. [ENGINE 1 — Job Queue Manager (Mansi D)](#8-engine-1--job-queue-manager-mansi-d)
9. [ENGINE 2 — Worker Registry (Shravya A)](#9-engine-2--worker-registry-shravya-a)
10. [ENGINE 3 — Failure Recovery Orchestrator (Adarsh W)](#10-engine-3--failure-recovery-orchestrator-adarsh-w)
11. [ENGINE 4 — Task State Machine (Tanmayee K)](#11-engine-4--task-state-machine-tanmayee-k)
12. [Database Schema & Indexes](#12-database-schema--indexes)
13. [Architecture Alternatives](#13-architecture-alternatives)
14. [CAP Theorem Choice](#14-cap-theorem-choice)
15. [Viva Q&A — All Engines](#15-viva-qa--all-engines)

---

## 1. System Overview & Architecture

### What We Built
A **distributed task processing system** where multiple worker processes pick up jobs from a shared PostgreSQL-backed queue, execute them concurrently, and recover automatically from failures — all without any external message broker (no Redis, no RabbitMQ, no Kafka).

### End-to-End Flow

```
Client (HTTP)
     │
     ▼
┌─────────────────────────────────────────────────────┐
│                  Fastify API Server                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────┐│
│  │  E1 Job  │  │  E2 Wkr  │  │  E3 Rec  │  │  E4  ││
│  │  Queue   │  │ Registry │  │ Orchestr │  │  FSM ││
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──┬───┘│
└───────┼─────────────┼─────────────┼────────────┼────┘
        │             │             │            │
        └─────────────┴──────┬──────┴────────────┘
                             │
                    PostgreSQL 16
                   (single source of truth)
```

### Four-Engine Responsibility Map

| Engine | Owner | Responsibility | Key Guarantee |
|--------|-------|---------------|---------------|
| **E1** | Mansi D | Persistent queue, lease assignment, priority scheduling | At-least-once delivery via leases |
| **E2** | Shravya A | Worker lifecycle, heartbeat, concurrency slots | No overload via reservation table |
| **E3** | Adarsh W | Failure detection, retry with backoff, requeue orchestration | Idempotent recovery pipeline |
| **E4** | Tanmayee K | Authoritative task status FSM, result storage | Monotonic state (no downgrade) |

---

## 2. Full Tech Stack

| Layer | Technology | Version | Why Chosen |
|-------|-----------|---------|-----------|
| Runtime | Node.js | 20 LTS | Non-blocking I/O, large ecosystem |
| Language | TypeScript | 5.x | Type safety, IDE support, compile-time errors |
| Web Framework | Fastify | 4.x | 2× faster than Express, schema validation built-in |
| ORM | Prisma | 5.x | Type-safe DB client, migration support |
| Database | PostgreSQL | 16 | ACID, `SELECT FOR UPDATE SKIP LOCKED`, JSON support |
| DB Container | Docker | - | Reproducible environment |
| Frontend | React | 18 | Component-based, hooks, concurrent features |
| Build Tool | Vite | 5.x | Fast HMR, ESM-first |
| CSS | Tailwind CSS | 3.x | Utility-first, no context switching |
| Testing | Vitest | 1.x | Jest-compatible, ESM-native, faster |
| Process Mgr | Native OS | - | Each worker = separate OS process |

---

## 3. Directory Structure

```
distributed_job_queue/
├── apps/
│   ├── api/                        ← Fastify API server
│   │   ├── src/
│   │   │   ├── server.ts           ← Entry point, route registration
│   │   │   ├── e1-job-queue/
│   │   │   │   └── engine.ts       ← Engine 1: queue logic
│   │   │   ├── e2-worker-registry/
│   │   │   │   └── engine.ts       ← Engine 2: worker management
│   │   │   ├── e3-failure-recovery/
│   │   │   │   └── engine.ts       ← Engine 3: recovery orchestration
│   │   │   └── e4-task-state/
│   │   │       └── engine.ts       ← Engine 4: FSM + results
│   │   └── dist/                   ← Compiled JS output
│   ├── worker/
│   │   ├── src/
│   │   │   └── worker.ts           ← Worker process (polls + executes)
│   │   └── dist/
│   └── web/
│       ├── src/
│       │   ├── App.tsx             ← React root
│       │   └── components/         ← Dashboard UI
│       └── dist/
├── packages/
│   └── database/
│       ├── prisma/
│       │   └── schema.prisma       ← ALL models defined here
│       └── src/
│           └── index.ts            ← Prisma client export
├── tests/
│   ├── unit/                       ← 24 unit tests
│   ├── integration/                ← 23 integration tests
│   └── acceptance/                 ← 5 acceptance tests
├── start-system.bat                ← One-click start (Windows)
├── run-demo.bat                    ← Demo scenarios
└── run-tests.bat                   ← Full test suite
```

---

## 4. Queueing Mechanism & Scheduling

### Queue Type: **PostgreSQL-backed Priority Queue**

We use **NO external message broker**. The queue lives entirely in the `queue_jobs` table in PostgreSQL.

```
Insertion → queue_jobs table (STATUS=PENDING)
         → Sorted by: priority DESC, created_at ASC
         → Polled by workers using SELECT FOR UPDATE SKIP LOCKED
         → Leased for 30 seconds
         → On completion: STATUS=COMPLETED
         → On failure: E3 retries or marks FAILED
```

### Scheduling Algorithm: **Priority + FIFO with Pessimistic Locking**

**Step 1 — Sort:** Jobs ordered by `(priority DESC, created_at ASC)` → higher priority first; ties broken by arrival time (FIFO).

**Step 2 — Lock:** `SELECT FOR UPDATE SKIP LOCKED` acquires a row-level lock atomically. Workers that cannot get the lock *skip* the row entirely (no blocking wait) and move to the next candidate.

**Step 3 — Lease:** The winning worker sets `status = ASSIGNED`, `assigned_to = worker_id`, `lease_expires_at = NOW() + 30s`.

**Exact SQL used:**
```sql
SELECT id, task_id, priority, payload
FROM queue_jobs
WHERE status = 'PENDING'
  AND (lease_expires_at IS NULL OR lease_expires_at < NOW())
ORDER BY priority DESC, created_at ASC
LIMIT 1
FOR UPDATE SKIP LOCKED;
```

**Complexity:**
- Insert: O(1) (append)
- Dequeue (poll): O(log N) for the B-tree index on `(priority DESC, created_at ASC)`
- Lock contention: O(1) per worker — skipped rows cost nothing

### Is it Sequential or Parallel?

| Scenario | Behavior |
|----------|----------|
| Multiple independent tasks, multiple workers | **Fully parallel** — each worker locks a different row |
| Task B depends on Task A's output | **Sequential** — Task B submitted only after A completes |
| Same task, two workers racing | **One wins** (SKIP LOCKED), other moves on |
| Worker has 3 concurrency slots | **Up to 3 tasks run async** inside one worker process |

**The system is parallel by default.** Sequential ordering is enforced by the application (submit B after A), not by the queue itself.

---

## 5. Thread & Concurrency Model

### Three Levels of Concurrency

```
Level 1: OS Processes
  Worker-001 (PID 1234)    Worker-002 (PID 5678)
       │                        │
       │  (no shared memory)    │
       ▼                        ▼

Level 2: Async Event Loop (Node.js libuv)
  Single thread per process
  Handles I/O callbacks, timers, promises
  Up to 3 concurrent async tasks via Promise.all

Level 3: libuv Thread Pool (size 4)
  File I/O, DNS, crypto — offloaded here
  Invisible to application code
```

### How Worker Concurrency Works (Code-Level)

```typescript
// worker.ts — simplified
const MAX_CONCURRENT = 3;
const activeTasks = new Set<Promise<void>>();

async function pollLoop() {
  while (true) {
    if (activeTasks.size < MAX_CONCURRENT) {
      const job = await fetchJob();         // calls E1 API
      if (job) {
        const p = executeJob(job)           // async, non-blocking
          .finally(() => activeTasks.delete(p));
        activeTasks.add(p);
      }
    }
    await sleep(1000);                      // poll every 1s
  }
}
```

**Key point:** `activeTasks.size < MAX_CONCURRENT` is the gate. When all 3 slots are occupied, the worker stops polling — preventing overload.

### How Threads Are Created

Workers are **OS processes**, not threads:
```powershell
# Terminal 1
node dist/worker.js          # PID assigned by OS → Worker-001

# Terminal 2
$env:WORKER_ID="worker-002"
node dist/worker.js          # Different PID → Worker-002
```

No `worker_threads` module is used. Each process has its own heap, V8 isolate, and event loop. Fault isolation is by OS process boundary — if Worker-002 crashes, Worker-001 is unaffected.

---

## 6. Parallel vs Sequential Decision

### How the System Decides

```
Task Submitted
      │
      ▼
  Any worker has
  free slot?        ──YES──▶  Assign immediately (parallel)
      │
     NO
      │
      ▼
  Wait in queue    ──next poll──▶  Worker frees up ──▶  Assign
```

### Data-Dependent Tasks

The system does **not** automatically detect data dependencies. The developer/client enforces ordering:

```
// WRONG: parallel submit when B needs A's output
submitTask(A)
submitTask(B)   // B might start before A finishes!

// CORRECT: sequential chaining
const resultA = await submitTask(A)
await waitUntilCompleted(resultA.taskId)
await submitTask(B, { input: resultA.output })
```

If tasks are truly independent, the client submits them all at once and they run in parallel. If they depend on each other, the client waits for completion before submitting the next. **This is the application-level protocol.**

### Inside a Worker: Parallel Slots

```
Worker-001
  Slot 1: [ ADDITION task  → executing → 300ms ]
  Slot 2: [ TEXT task      → executing → 800ms ]
  Slot 3: [ DATA task      → executing → 1200ms]

All three are awaited concurrently via Promise.all-style logic.
No slot waits for another unless they share a database row (which they don't).
```

---

## 7. Task Types & Wire Formats

### Supported Task Types

| Task Type | Input Schema | Output Schema | Behavior |
|-----------|-------------|---------------|----------|
| `ADDITION` | `{ a: number, b: number }` | `{ result: number }` | Returns `a + b` |
| `TEXT_PROCESSING` | `{ text: string }` | `{ processed: string, wordCount: number }` | Uppercases + counts words |
| `DATA_PROCESSING` | `{ data: number[] }` | `{ sum, avg, min, max, count }` | Statistical summary |
| `FAIL_ONCE` | `{ attempt?: number }` | `{ result: string }` | Fails first attempt, succeeds on retry |
| `ALWAYS_FAIL` | `{}` | — | Always throws, used for error path testing |

### HTTP Wire Format — Submit Task

**Request:**
```http
POST /api/tasks HTTP/1.1
Content-Type: application/json

{
  "type": "ADDITION",
  "payload": { "a": 10, "b": 20 },
  "priority": 5,
  "idempotencyKey": "req-abc-123"
}
```

**Response (201 Created):**
```json
{
  "taskId": "clxyz1234...",
  "status": "PENDING",
  "queueJobId": "clxyz5678...",
  "message": "Task submitted successfully"
}
```

### HTTP Wire Format — Worker Poll

**Request:**
```http
POST /api/workers/worker-001/jobs/poll HTTP/1.1
Content-Type: application/json

{ "workerId": "worker-001" }
```

**Response (200 OK — job found):**
```json
{
  "jobId": "clxyz5678...",
  "taskId": "clxyz1234...",
  "type": "ADDITION",
  "payload": { "a": 10, "b": 20 },
  "leaseExpiresAt": "2026-11-05T18:45:00.000Z"
}
```

**Response (204 No Content — queue empty):** *(no body)*

### HTTP Wire Format — Complete Job

```http
POST /api/workers/worker-001/jobs/clxyz5678/complete HTTP/1.1
Content-Type: application/json

{
  "result": { "result": 30 },
  "taskId": "clxyz1234..."
}
```

---

## 8. ENGINE 1 — Job Queue Manager (Mansi D)

> **Responsibility:** Accepts tasks from clients, persists them in a priority queue, assigns leases to workers, handles lease expiry, provides requeue interface for E3.

### 8.1 Key Functions

| Function | Called By | Purpose |
|----------|----------|---------|
| `submitTask()` | Client API | Insert task + queue_job, return idempotency-safe response |
| `pollForJob()` | Worker | SELECT FOR UPDATE SKIP LOCKED, assign lease |
| `completeJob()` | Worker | Mark job COMPLETED, trigger E4 |
| `failAssignment()` | Worker / E3 | Mark job FAILED, update QueueJob status |
| `renewLease()` | Worker (heartbeat) | Extend `lease_expires_at` by 30s |
| `checkExpiredLeases()` | Background timer | Find expired leases → notify E3 |
| `requeueTask()` | **E3** (recovery) | Reset job to PENDING for retry |
| `getActiveTasksForWorker()` | **E3** | List current assignments of a crashed worker |

### 8.2 Idempotency Key Mechanism

```
Client sends idempotencyKey = "req-abc-123"
         │
         ▼
   SELECT * FROM tasks WHERE idempotency_key = "req-abc-123"
         │
   Found? ──YES──▶ Return existing task (no duplicate insert)
         │
        NO
         │
         ▼
   BEGIN TRANSACTION
   INSERT INTO tasks (...)
   INSERT INTO queue_jobs (task_id, status='PENDING', ...)
   COMMIT
         │
         ▼
   Return new taskId
```

**Why:** Network retries from clients must not create duplicate jobs. The idempotency key (UUID or client-generated string) acts as a dedup key with a unique index on `tasks.idempotency_key`.

### 8.3 Prisma Model — QueueJob

```prisma
model QueueJob {
  id              String          @id @default(cuid())
  taskId          String          @map("task_id")
  status          QueueJobStatus  @default(PENDING)
  priority        Int             @default(0)
  payload         Json
  assignedTo      String?         @map("assigned_to")
  leaseExpiresAt  DateTime?       @map("lease_expires_at")
  attempts        Int             @default(0)
  maxAttempts     Int             @default(3)      @map("max_attempts")
  createdAt       DateTime        @default(now())  @map("created_at")
  updatedAt       DateTime        @updatedAt       @map("updated_at")

  task            Task            @relation(fields: [taskId], references: [id])

  @@map("queue_jobs")
}

enum QueueJobStatus {
  PENDING
  ASSIGNED
  COMPLETED
  FAILED
}
```

### 8.4 Lease Lifecycle

```
Job Created
    │  status = PENDING, lease_expires_at = NULL
    ▼
Worker Polls → SELECT FOR UPDATE SKIP LOCKED
    │  status = ASSIGNED
    │  assigned_to = "worker-001"
    │  lease_expires_at = NOW() + 30s
    ▼
Lease Renew (every 15s)
    │  lease_expires_at = NOW() + 30s  (sliding window)
    ▼
Worker Completes
    │  status = COMPLETED
    ▼
Worker Crashes (no renewal)
    │  lease_expires_at < NOW()  → expired
    ▼
checkExpiredLeases() fires
    │  Notifies E3 → E3 calls requeueTask()
    ▼
requeueTask() resets
    │  status = PENDING
    │  assigned_to = NULL
    │  lease_expires_at = NULL
    │  attempts++
```

### 8.5 Priority + FIFO Details

- **Priority range:** 0 (lowest) to 10 (highest). Default = 0.
- **B-tree composite index:** `(priority DESC, created_at ASC)` — PostgreSQL uses this for ORDER BY without a full table scan.
- **FIFO guarantee:** Among same-priority jobs, the oldest (smallest `created_at`) is always served first.
- **Index name:** `idx_queue_jobs_priority_created`

### 8.6 API Endpoints — E1

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/tasks` | Submit new task |
| `GET` | `/api/tasks/:taskId` | Get task status |
| `GET` | `/api/tasks` | List all tasks |
| `POST` | `/api/workers/:workerId/jobs/poll` | Worker polls for next job |
| `POST` | `/api/workers/:workerId/jobs/:jobId/complete` | Mark job completed |
| `POST` | `/api/workers/:workerId/jobs/:jobId/fail` | Mark job failed |
| `POST` | `/api/workers/:workerId/jobs/:jobId/renew` | Renew lease |
| `GET` | `/api/queue/stats` | Queue depth, assigned count, etc. |

---

## 9. ENGINE 2 — Worker Registry (Shravya A)

> **Responsibility:** Register/deregister workers, track liveness via heartbeats, manage concurrency slots via reservation table, emit crash events to E3.

### 9.1 Key Functions

| Function | Called By | Purpose |
|----------|----------|---------|
| `registerWorker()` | Worker startup | Insert worker row, status = IDLE |
| `updateHeartbeat()` | Worker (every 5s) | Update `last_heartbeat_at` |
| `checkWorkerLiveness()` | Background timer | Detect stale heartbeats |
| `markWorkerUnavailable()` | Liveness check | status = UNAVAILABLE, emit event |
| `createReservation()` | E1 (on job assign) | Increment slot usage |
| `releaseReservation()` | E1 (on job complete/fail) | Decrement slot usage |
| `getAvailableWorkers()` | E1 | Workers with free concurrency slots |
| `deregisterWorker()` | Worker shutdown | status = DISCONNECTED |

### 9.2 Heartbeat Sliding Window

**Formula:**

$$\Delta t = \text{NOW()} - \text{last\_heartbeat\_at}$$

$$\Delta t > 6000\text{ ms} \implies \text{worker marked UNAVAILABLE}$$

```
Worker sends heartbeat every 5000ms
Liveness checker fires every 3000ms

Timeline:
  t=0    Worker sends HB → last_heartbeat_at = t
  t=5    Worker sends HB → last_heartbeat_at = t
  t=10   Worker CRASHES  (no more heartbeats)
  t=11   Checker: NOW - last_HB = 1s  → OK
  t=14   Checker: NOW - last_HB = 4s  → OK
  t=16   Checker: NOW - last_HB = 6s  → ⚠️ UNAVAILABLE
         → emit "worker.unavailable" event
         → E3 triggered
```

**Why 6 seconds?** Gives one full missed heartbeat period (5s) plus 1s tolerance for network jitter.

### 9.3 Concurrency Locking — Reservation Pattern

The concurrency gate uses **two-phase pessimistic locking:**

```sql
-- Phase 1: Lock the worker row
SELECT * FROM workers
WHERE id = 'worker-001'
FOR UPDATE;             -- row-level exclusive lock

-- Phase 2: Check capacity
SELECT COUNT(*) FROM worker_reservations
WHERE worker_id = 'worker-001'
  AND status = 'ACTIVE';

-- If count < concurrency_limit:
INSERT INTO worker_reservations (worker_id, job_id, status)
VALUES ('worker-001', 'job-xyz', 'ACTIVE');

-- Release lock (COMMIT)
```

**Decision rule:** `active_reservation_count < concurrency_limit` → assign job

**Default concurrency_limit:** 3 (configurable via env var `WORKER_CONCURRENCY`)

### 9.4 Prisma Models — E2

```prisma
model Worker {
  id               String        @id
  status           WorkerStatus  @default(IDLE)
  concurrencyLimit Int           @default(3)   @map("concurrency_limit")
  lastHeartbeatAt  DateTime?     @map("last_heartbeat_at")
  registeredAt     DateTime      @default(now()) @map("registered_at")
  metadata         Json?

  reservations     WorkerReservation[]
  events           WorkerEvent[]

  @@map("workers")
}

enum WorkerStatus {
  IDLE
  BUSY
  UNAVAILABLE
  DISCONNECTED
}

model WorkerReservation {
  id        String            @id @default(cuid())
  workerId  String            @map("worker_id")
  jobId     String            @map("job_id")
  status    ReservationStatus @default(ACTIVE)
  createdAt DateTime          @default(now()) @map("created_at")
  updatedAt DateTime          @updatedAt      @map("updated_at")

  worker    Worker            @relation(fields: [workerId], references: [id])

  @@map("worker_reservations")
}

enum ReservationStatus {
  ACTIVE
  RELEASED
}

model WorkerEvent {
  id         String   @id @default(cuid())
  workerId   String   @map("worker_id")
  eventType  String   @map("event_type")  // "worker.registered", "worker.unavailable"
  payload    Json
  processedAt DateTime? @map("processed_at")
  createdAt  DateTime  @default(now()) @map("created_at")

  worker     Worker   @relation(fields: [workerId], references: [id])

  @@map("worker_events")
}
```

### 9.5 Worker Crash → E3 Notification Chain

```
Worker-002 crashes
       │
       │  (no heartbeat for 6s)
       ▼
E2: checkWorkerLiveness()
       │  status = UNAVAILABLE
       │  INSERT INTO worker_events {type: "worker.unavailable", workerId: "worker-002"}
       ▼
E3: processWorkerEvents() (polls every 5s)
       │  Reads unprocessed worker_events
       │  Finds all jobs assigned to "worker-002"  (via E1.getActiveTasksForWorker)
       │  Triggers recovery pipeline for each
       ▼
E1: requeueTask() — jobs returned to PENDING
E4: updateTaskStatus() — task set to PENDING
```

### 9.6 API Endpoints — E2

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/workers/register` | Register new worker |
| `POST` | `/api/workers/:workerId/heartbeat` | Send heartbeat |
| `DELETE` | `/api/workers/:workerId` | Deregister worker |
| `GET` | `/api/workers` | List all workers + status |
| `GET` | `/api/workers/:workerId` | Get specific worker details |
| `GET` | `/api/workers/:workerId/slots` | Get concurrency slot usage |

---

## 10. ENGINE 3 — Failure Recovery Orchestrator (Adarsh W)

> **Responsibility:** Detect all failure modes (worker crash, lease expiry, task error), deduplicate recovery events, classify errors, apply bounded exponential backoff, orchestrate requeue via E1, update authoritative state via E4.

> [!NOTE]
> Engine 3 is the **central nervous system** of fault tolerance. It is called by E1 (expired leases), E2 (worker crashes), and workers (task errors). It calls E1 (requeue), E4 (status update), and maintains its own audit tables.

### 10.1 Recovery Pipeline — 6 Steps

```mermaid
flowchart TD
    A["Failure Event Arrives\n(lease expiry / worker crash / task error)"] --> B

    B["Step 1: Idempotent Inbox Check\nLook up event_id in recovery_event_inbox\nAlready processed? → SKIP"] --> C

    C["Step 2: E4 Pre-flight Check\nCall E4.getTaskStatus(taskId)\nTask already COMPLETED or terminal FAILED? → SKIP"] --> D

    D["Step 3: Error Classification\nFatal? → go to Step 6\nTransient? → continue"] --> E

    E["Step 4: Backoff Calculation\ndelay = min(base × 2^attempt, maxDelay) × jitter\nSchedule retry after delay"] --> F

    F["Step 5: Requeue via E1\nCall E1.requeueTask(jobId)\nCall E4.updateTaskStatus(PENDING)"] --> G

    G["Step 6: Audit Trail\nInsert RecoveryRecord\nInsert RecoveryHistory entry\nMark inbox event PROCESSED"]

    D -- "attempts ≥ maxAttempts OR Fatal" --> H["Terminal Failure\nCall E4.updateTaskStatus(FAILED)\nInsert RecoveryRecord outcome=TERMINAL_FAILURE\nNo requeue"]
```

### 10.2 Idempotent Inbox Deduplication

**Problem:** Network retries, timer double-fires, and at-least-once delivery can cause the same failure event to arrive multiple times. Without dedup, the same job could be requeued N times.

**Solution:** Every incoming recovery event carries a unique `eventId`. Before processing:

```typescript
// E3 engine.ts — simplified
async function handleFailureEvent(eventId: string, jobId: string, taskId: string) {
  // Step 1: Check inbox
  const existing = await prisma.recoveryEventInbox.findUnique({
    where: { eventId }
  });
  if (existing?.processedAt) {
    console.log(`Event ${eventId} already processed — skipping`);
    return;   // ← idempotent exit
  }

  // Mark as processing (optimistic)
  await prisma.recoveryEventInbox.upsert({
    where: { eventId },
    create: { eventId, jobId, taskId },
    update: {}
  });

  // ... rest of pipeline ...

  // Mark as done
  await prisma.recoveryEventInbox.update({
    where: { eventId },
    data: { processedAt: new Date() }
  });
}
```

**Prisma Model:**
```prisma
model RecoveryEventInbox {
  id          String    @id @default(cuid())
  eventId     String    @unique @map("event_id")   // ← unique constraint = dedup key
  jobId       String    @map("job_id")
  taskId      String    @map("task_id")
  processedAt DateTime? @map("processed_at")
  createdAt   DateTime  @default(now()) @map("created_at")

  @@map("recovery_event_inbox")
}
```

### 10.3 E4 Pre-flight Check — Lost ACK Problem

**Problem (Lost ACK):**
```
Worker executes job → sends complete() to API
API processes → marks COMPLETED in E4
API sends 200 OK → response lost in transit
Worker times out → retries → sends fail() to API
E3 triggered → tries to requeue a COMPLETED job!
```

**Solution:** Before any recovery action, E3 calls E4 to get the authoritative task status:

```typescript
// Step 2 of recovery pipeline
const authoritativeStatus = await e4Engine.getTaskStatus(taskId);

if (authoritativeStatus === 'COMPLETED' || authoritativeStatus === 'TERMINAL_FAILED') {
  // Job already in final state — do NOT requeue
  await markInboxProcessed(eventId);
  return;
}
// Safe to proceed with recovery
```

**Why E4 is authoritative:** E4's state machine enforces monotonic transitions (see E4 section). Once COMPLETED, it can never go back. E3 trusts E4 as the single source of truth for final states.

### 10.4 Error Classification Table

| Error Type | Classification | Action |
|-----------|---------------|--------|
| Worker crash (heartbeat timeout) | Transient | Requeue with backoff |
| Lease expiry (worker hung/slow) | Transient | Requeue with backoff |
| `ALWAYS_FAIL` task type | Fatal | Mark terminal FAILED immediately |
| `attempts >= maxAttempts` | Fatal (exhausted) | Mark terminal FAILED |
| DB connection lost | Transient | Requeue with backoff |
| `FAIL_ONCE` first attempt | Transient | Requeue (will succeed on retry) |
| Invalid payload schema | Fatal | Mark terminal FAILED |
| Out of memory in worker | Transient | Requeue with backoff |

**Classification logic in code:**
```typescript
function classifyError(error: TaskError, attempts: number, maxAttempts: number): 'FATAL' | 'TRANSIENT' {
  if (attempts >= maxAttempts) return 'FATAL';
  if (error.code === 'ALWAYS_FAIL') return 'FATAL';
  if (error.code === 'INVALID_PAYLOAD') return 'FATAL';
  return 'TRANSIENT';
}
```

### 10.5 Exponential Backoff with Jitter

**Mathematical Formula:**

$$\text{delay} = \min\!\left(\text{baseDelay} \times 2^{\text{attempt}},\ \text{maxDelay}\right) \times \left(1 + \text{jitter} \times U(-1, 1)\right)$$

Where:
- $\text{baseDelay} = 1000\text{ ms}$
- $\text{maxDelay} = 30{,}000\text{ ms}$
- $\text{jitter} = 0.1$ (10%)
- $U(-1, 1)$ = uniform random in \[-1, +1\]

**TypeScript Implementation:**
```typescript
function calculateBackoffDelay(attempt: number): number {
  const baseDelay = 1000;        // 1 second
  const maxDelay = 30_000;       // 30 seconds
  const jitterFactor = 0.1;      // ±10%

  const exponential = baseDelay * Math.pow(2, attempt);
  const capped = Math.min(exponential, maxDelay);
  const jitter = 1 + jitterFactor * (Math.random() * 2 - 1);  // ×(0.9 to 1.1)

  return Math.floor(capped * jitter);
}
```

**Backoff Table (no jitter, for reference):**

| Attempt | Base Delay | With Jitter Range |
|---------|-----------|------------------|
| 0 | 1,000 ms | 900 – 1,100 ms |
| 1 | 2,000 ms | 1,800 – 2,200 ms |
| 2 | 4,000 ms | 3,600 – 4,400 ms |
| 3 | 8,000 ms | 7,200 – 8,800 ms |
| 4 | 16,000 ms | 14,400 – 17,600 ms |
| 5+ | 30,000 ms | 27,000 – 33,000 ms (capped) |

**Why jitter?** Without it, all workers that fail simultaneously will retry at the exact same instant, causing a thundering herd. Jitter spreads retries across time.

### 10.6 Requeue Handshake

```
E3 decides to retry (transient error, attempts < max)
         │
         ├──▶ E1.requeueTask(jobId)
         │        └── UPDATE queue_jobs SET status='PENDING',
         │                assigned_to=NULL, lease_expires_at=NULL,
         │                attempts=attempts+1
         │                WHERE id=jobId
         │
         ├──▶ E4.updateTaskStatus(taskId, 'PENDING')
         │        └── Monotonic check: PENDING < RUNNING < COMPLETED/FAILED
         │            Allowed transition: FAILED→PENDING (retry)
         │
         └──▶ INSERT INTO recovery_records (taskId, jobId, outcome='REQUEUED', attempt=N)
              INSERT INTO recovery_history (recoveryRecordId, event='REQUEUED', ...)
```

### 10.7 Recovery Audit Tables

```prisma
model RecoveryRecord {
  id          String          @id @default(cuid())
  taskId      String          @map("task_id")
  jobId       String          @map("job_id")
  outcome     RecoveryOutcome
  attempt     Int
  errorCode   String?         @map("error_code")
  createdAt   DateTime        @default(now()) @map("created_at")
  updatedAt   DateTime        @updatedAt      @map("updated_at")

  history     RecoveryHistory[]

  @@map("recovery_records")
}

enum RecoveryOutcome {
  REQUEUED
  TERMINAL_FAILURE
  SKIPPED_ALREADY_COMPLETE
  SKIPPED_DUPLICATE
}

model RecoveryHistory {
  id               String   @id @default(cuid())
  recoveryRecordId String   @map("recovery_record_id")
  event            String                             // "STARTED", "REQUEUED", "TERMINAL_FAILURE"
  metadata         Json?
  createdAt        DateTime @default(now()) @map("created_at")

  record           RecoveryRecord @relation(fields: [recoveryRecordId], references: [id])

  @@map("recovery_history")
}
```

### 10.8 API Endpoints — E3

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/recovery/handle` | Trigger recovery for a job (called by E1/E2) |
| `GET` | `/api/recovery/records` | List all recovery records |
| `GET` | `/api/recovery/records/:taskId` | Recovery history for a task |
| `POST` | `/api/recovery/process-events` | Manual trigger: process pending worker events |

### 10.9 Worker Crash Full Recovery Flow

```
E2 detects Worker-002 crash (heartbeat timeout)
         │
         ▼
E2 emits: worker_events { type: "worker.unavailable", workerId: "worker-002" }
         │
         ▼
E3 polls worker_events (every 5s)
         │
         ▼
E3: getActiveTasksForWorker("worker-002")  → [job-A, job-B, job-C]
         │
         ▼
For EACH job:
  ├── Idempotent inbox check (skip if seen)
  ├── E4 pre-flight (skip if already COMPLETED)
  ├── Error classification (worker crash = TRANSIENT)
  ├── Backoff calculation (delay = f(attempt))
  ├── E1.requeueTask()   → job back to PENDING
  ├── E4.updateTaskStatus(PENDING)
  └── Audit: RecoveryRecord, RecoveryHistory
         │
         ▼
Next available worker picks up job-A, job-B, job-C
```

---

## 11. ENGINE 4 — Task State Machine (Tanmayee K)

> **Responsibility:** Maintain the single authoritative task status, enforce monotonic (no-downgrade) state transitions, store task results with exactly-once guarantee, provide status to E3 for pre-flight checks.

### 11.1 Task Status FSM

```mermaid
stateDiagram-v2
    [*] --> PENDING : registerTask()

    PENDING --> RUNNING : recordTaskStarted()
    RUNNING --> COMPLETED : recordTaskCompleted()
    RUNNING --> FAILED : recordTaskFailure()
    FAILED --> PENDING : E3 requeue (retry allowed)
    PENDING --> FAILED : E3 terminal (max attempts)

    COMPLETED --> [*]
    FAILED --> [*] : terminal failure
```

**Monotonic Rule:** No transition is allowed if `newStatus <= currentStatus` in the ordering:

```
PENDING(0) < RUNNING(1) < COMPLETED(2) / FAILED(2)
```

Except for the deliberate retry path: `FAILED → PENDING` (allowed by E3 only).

### 11.2 Monotonic State Guarantee — SQL Enforcement

```sql
-- E4: recordTaskStarted() — only if currently PENDING
UPDATE tasks
SET status = 'RUNNING', started_at = NOW()
WHERE id = :taskId
  AND status = 'PENDING';          -- ← monotonic WHERE clause

-- If 0 rows updated: status was not PENDING → concurrent update won → safe skip
```

```sql
-- E4: recordTaskCompleted() — only if currently RUNNING
UPDATE tasks
SET status = 'COMPLETED', completed_at = NOW()
WHERE id = :taskId
  AND status = 'RUNNING';          -- ← prevents double-complete
```

**Why this matters:** If two workers somehow both try to complete the same task (should not happen with SKIP LOCKED, but defensively), only one `UPDATE` will match the WHERE clause. The second gets 0 rows updated and is a no-op.

### 11.3 Prisma Models — E4

```prisma
model Task {
  id              String      @id @default(cuid())
  type            TaskType
  status          TaskStatus  @default(PENDING)
  payload         Json
  idempotencyKey  String?     @unique @map("idempotency_key")
  priority        Int         @default(0)
  createdAt       DateTime    @default(now()) @map("created_at")
  startedAt       DateTime?   @map("started_at")
  completedAt     DateTime?   @map("completed_at")
  updatedAt       DateTime    @updatedAt      @map("updated_at")

  attempts        TaskAttempt[]
  result          TaskResult?
  queueJobs       QueueJob[]

  @@map("tasks")
}

enum TaskStatus {
  PENDING
  RUNNING
  COMPLETED
  FAILED
}

enum TaskType {
  ADDITION
  TEXT_PROCESSING
  DATA_PROCESSING
  FAIL_ONCE
  ALWAYS_FAIL
}

model TaskAttempt {
  id          String    @id @default(cuid())
  taskId      String    @map("task_id")
  workerId    String    @map("worker_id")
  attemptNumber Int     @map("attempt_number")
  status      String                           // "STARTED", "COMPLETED", "FAILED"
  startedAt   DateTime  @default(now())  @map("started_at")
  completedAt DateTime? @map("completed_at")
  error       String?

  task        Task      @relation(fields: [taskId], references: [id])

  @@map("task_attempts")
}

model TaskResult {
  id        String   @id @default(cuid())
  taskId    String   @unique @map("task_id")   // ← UNIQUE = exactly-one result
  result    Json
  createdAt DateTime @default(now()) @map("created_at")

  task      Task     @relation(fields: [taskId], references: [id])

  @@map("task_results")
}

model ProcessedEvent {
  id          String   @id @default(cuid())
  eventId     String   @unique @map("event_id")   // dedup for E4 events
  eventType   String   @map("event_type")
  processedAt DateTime @default(now()) @map("processed_at")

  @@map("processed_events")
}
```

### 11.4 Key Functions — E4

| Function | Caller | Action |
|----------|--------|--------|
| `registerTask()` | E1 (on submit) | INSERT task with status=PENDING |
| `recordTaskStarted()` | Worker (on poll) | UPDATE status=RUNNING WHERE status=PENDING |
| `recordTaskCompleted()` | Worker (on complete) | UPDATE status=COMPLETED, INSERT TaskResult |
| `recordTaskFailure()` | Worker / E3 | UPDATE status=FAILED, INSERT TaskAttempt error |
| `updateTaskStatus()` | **E3** | Arbitrary status update (retry path) |
| `getTaskStatus()` | **E3** | Pre-flight authoritative status read |
| `getTaskResult()` | Client | Fetch result JSON |

### 11.5 Exactly-One Result Guarantee

```prisma
model TaskResult {
  taskId String @unique   // ← PostgreSQL UNIQUE index
}
```

If a worker double-reports completion (network retry), the second `INSERT INTO task_results` will violate the unique constraint on `task_id` → PostgreSQL throws → Fastify catches → 409 Conflict returned → no duplicate result stored.

### 11.6 API Endpoints — E4

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/tasks/:taskId/status` | Get authoritative status |
| `GET` | `/api/tasks/:taskId/result` | Get task result |
| `GET` | `/api/tasks/:taskId/attempts` | Get all attempt history |
| `POST` | `/api/tasks/:taskId/started` | Record task started |
| `POST` | `/api/tasks/:taskId/completed` | Record completion + result |
| `POST` | `/api/tasks/:taskId/failed` | Record failure |

---

## 12. Database Schema & Indexes

### Complete Table Inventory

| Table | Engine | Purpose |
|-------|--------|---------|
| `tasks` | E4 | Authoritative task record + FSM status |
| `task_attempts` | E4 | Per-attempt history |
| `task_results` | E4 | Stored output (unique per task) |
| `processed_events` | E4 | E4-level event dedup |
| `queue_jobs` | E1 | Priority queue + lease tracking |
| `workers` | E2 | Worker registry + heartbeat |
| `worker_reservations` | E2 | Concurrency slot tracking |
| `worker_events` | E2 | Outbox events (crash notifications) |
| `recovery_records` | E3 | Recovery attempt audit |
| `recovery_history` | E3 | Per-recovery step audit |
| `recovery_event_inbox` | E3 | Idempotent event dedup |

### Key Indexes

| Index Name | Table | Columns | Purpose |
|-----------|-------|---------|---------|
| `idx_queue_jobs_priority_created` | `queue_jobs` | `(priority DESC, created_at ASC)` | O(log N) priority dequeue |
| `idx_queue_jobs_status` | `queue_jobs` | `(status)` | Fast filter PENDING/ASSIGNED |
| `idx_queue_jobs_lease` | `queue_jobs` | `(lease_expires_at)` | Expired lease detection |
| `idx_workers_status` | `workers` | `(status)` | Available worker lookup |
| `idx_workers_heartbeat` | `workers` | `(last_heartbeat_at)` | Stale heartbeat detection |
| `idx_recovery_inbox_event` | `recovery_event_inbox` | `(event_id)` | O(1) dedup lookup |
| `tasks_idempotency_key` | `tasks` | `(idempotency_key)` UNIQUE | Dedup submit |
| `task_results_task_id` | `task_results` | `(task_id)` UNIQUE | Exactly-one result |

---

## 13. Architecture Alternatives

> [!NOTE]
> We deliberately chose PostgreSQL-only for simplicity, ACID compliance, and no extra infrastructure. Here's how it compares to alternatives.

| Component | Our Choice | Alternative 1 | Alternative 2 | Trade-off |
|-----------|-----------|--------------|--------------|----------|
| **Queue** | PostgreSQL (`queue_jobs`) | Redis + BullMQ | RabbitMQ | PostgreSQL = ACID, no extra infra; Redis = faster but volatile; RabbitMQ = rich routing but ops overhead |
| **Worker Comms** | HTTP REST (Fastify) | gRPC | WebSockets | HTTP = universal, easy to debug; gRPC = binary, faster, type-safe; WebSockets = bidirectional push |
| **Concurrency** | Multi-process | `worker_threads` | Cluster module | Multi-process = fault isolation; threads = shared heap; cluster = load balancing |
| **Scheduling** | SKIP LOCKED | App-level lock (Redis) | Polling with optimistic lock | SKIP LOCKED = DB-native, no extra infra; Redis = fast but separate system |
| **Event Bus** | DB outbox pattern | Kafka | EventEmitter | DB outbox = durable, same ACID tx; Kafka = scalable, ordered; EventEmitter = in-memory, lost on crash |
| **Backoff** | Exponential + jitter | Fixed interval | Linear backoff | Exponential = thundering herd prevention; Fixed = predictable but bursty |
| **State Machine** | SQL WHERE guard | Redis distributed lock | Application mutex | SQL = serialized by DB; Redis = fast but separate failure domain |

---

## 14. CAP Theorem Choice

**We chose: CP (Consistency + Partition Tolerance)**

| Property | Our Choice | Rationale |
|----------|-----------|----------|
| **Consistency** | ✅ Yes | ACID transactions, monotonic FSM, SKIP LOCKED prevent phantom reads |
| **Availability** | ❌ Sacrificed | If PostgreSQL is down, the system rejects requests (no queue served) |
| **Partition Tolerance** | ✅ Yes | Multiple workers can be isolated; they reconnect and resume |

**Why CP over AP?**

A job processing system where duplicate execution is unacceptable (e.g., charging a payment, sending an email) must prioritize consistency. It is safer to reject a request than to process it twice.

**Where availability is not fully sacrificed:** Worker processes are independent OS processes. If one crashes, others continue. Only the PostgreSQL node is a single point of failure (acceptable for a university project; in production, Patroni/Aurora for HA).

---

## 15. Viva Q&A — All Engines

### Q1: Why PostgreSQL instead of Redis for the queue?
**A:** Redis is fast but volatile — data is lost on crash unless `appendfsync always` is set, which degrades performance. PostgreSQL gives us ACID durability, transactional reads with SKIP LOCKED, and no extra infrastructure. For a university project, one less external dependency simplifies setup. The trade-off is throughput: PostgreSQL handles ~10K enqueue/dequeue per second, vs Redis at ~100K/s.

---

### Q2: What prevents two workers from picking the same job? (E1)
**A:** `SELECT FOR UPDATE SKIP LOCKED`. When Worker-001 locks job-A, the row is exclusively locked. Worker-002's identical query sees the lock and **skips** job-A, moving to job-B. No blocking wait, no duplicate assignment. This is a PostgreSQL-native primitive designed exactly for queue workloads.

---

### Q3: What happens if a worker crashes mid-task? (E1 + E3)
**A:** The worker's lease expires (30s timeout). E1's `checkExpiredLeases()` background timer fires every 15 seconds. It finds the stale lease and calls E3's recovery pipeline. E3 checks E4 (pre-flight: not already completed?), classifies the error (worker crash = transient), calculates backoff, calls E1.requeueTask(), and updates E4 status to PENDING. The job re-enters the queue for the next available worker.

---

### Q4: How do you prevent duplicate recovery? (E3)
**A:** Idempotent inbox table (`recovery_event_inbox`). Every failure event has a unique `eventId`. Before processing, E3 looks up this ID. If `processedAt` is set, the event is skipped. This handles: timer double-fires, network retries from E1/E2, and duplicate worker crash notifications.

---

### Q5: How does E3 know a task isn't already completed when recovering? (E3 + E4)
**A:** E4 Pre-flight check. E3 calls `e4Engine.getTaskStatus(taskId)` before any recovery action. If E4 returns `COMPLETED` or final `FAILED`, E3 skips recovery and marks the inbox event as processed. This solves the "Lost ACK" problem: worker completes → ACK lost → E3 triggered → would wrongly requeue a done task.

---

### Q6: What guarantees only one result is stored per task? (E4)
**A:** A `UNIQUE` constraint on `task_results.task_id`. If a worker double-reports completion (network retry), the second `INSERT` throws a unique constraint violation. PostgreSQL rejects it. Fastify catches it and returns 409 Conflict. The original result is preserved.

---

### Q7: How does E2 detect worker crashes without polling each worker? (E2)
**A:** Inverse heartbeat: workers push heartbeats to E2 every 5 seconds. E2 runs a liveness checker every 3 seconds that queries `SELECT * FROM workers WHERE last_heartbeat_at < NOW() - 6s`. This is O(N) in workers but uses an index on `last_heartbeat_at`. No per-worker connection needed — the absence of heartbeats is detected passively.

---

### Q8: Can the same task run on two workers simultaneously? (E1 + E2)
**A:** No. Three mechanisms prevent this: (1) `SELECT FOR UPDATE SKIP LOCKED` ensures only one worker gets the queue_jobs row, (2) WorkerReservation records enforce concurrency limits, (3) E4's `recordTaskStarted()` uses `UPDATE WHERE status='PENDING'` — only one UPDATE can match, the other gets 0 rows.

---

### Q9: Why bounded exponential backoff with jitter? (E3)
**A:** Bounded: uncapped exponential could delay a retry by hours; `maxDelay = 30s` keeps recovery prompt. Exponential: linear backoff can still produce thundering herds at equal intervals; exponential naturally spreads retries. Jitter: even with exponential, if 100 tasks all fail at t=0, they'd all retry at t=1s, t=2s, etc. — synchronized waves. ±10% jitter de-synchronizes them.

---

### Q10: What is the system's CAP theorem position? (Architecture)
**A:** CP — Consistency + Partition Tolerance. We sacrifice availability: if PostgreSQL is unavailable, jobs are not served (the API returns 503). We prioritize consistency: a job is never duplicated or lost silently. Workers are partition-tolerant — they can be killed and reconnected independently. In production, we'd add PostgreSQL High Availability (Patroni, PgBouncer) to recover availability without sacrificing consistency.

---

> [!TIP]
> **For E3 (Adarsh):** Be ready to draw the 6-step recovery pipeline on the board. Know the idempotent inbox table schema by heart. Know the backoff formula. Know the difference between `SKIPPED_ALREADY_COMPLETE` and `SKIPPED_DUPLICATE` outcomes.

> [!TIP]
> **For E1 (Mansi):** Know the exact SQL for `SELECT FOR UPDATE SKIP LOCKED`. Know the QueueJob status enum values. Be ready to explain why `lease_expires_at` uses a sliding window, not a one-shot timer.

> [!TIP]
> **For E2 (Shravya):** Know the heartbeat formula (Δt > 6000ms → UNAVAILABLE). Know the two-phase locking pattern for concurrency (lock worker row, then check reservation count). Know what event E2 emits to trigger E3.

> [!TIP]
> **For E4 (Tanmayee):** Know the FSM transitions. Know why `UPDATE WHERE status='RUNNING'` is the monotonic guard. Know the unique constraint on `task_results`. Know the allowed retry path (`FAILED → PENDING` via E3 only).

---

*Generated for KLE Technological University, Team 11, Course 25ECAC214*
*Guide: Ms. Pooja Shettar | Prepared with Antigravity AI*
