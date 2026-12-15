"""
Failure Recovery Engine (E3) Core Orchestrator.
Coordinates recovery workflows, enforces boundaries, applies retry policies,
and ensures idempotent, fault-tolerant execution.
"""

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple, Union
from pydantic import ValidationError

from failure_recovery_engine.clock import Clock, SystemClock
from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.metrics import RecoveryMetrics
from failure_recovery_engine.models import (
    ActiveWorkerTask,
    FailureDetails,
    RecoveryAuditRecord,
    RecoveryOutcomeType,
    RequeueRequest,
    TaskAttemptFailedEvent,
    TaskSnapshot,
    TaskStatus,
    TaskStatusUpdateRequest,
    WorkerUnavailableEvent,
)
from failure_recovery_engine.policy import RetryDecision, RetryPolicy
from failure_recovery_engine.store import RecoveryStore
from interfaces.queue_engine import IQueueDispatchEngine
from interfaces.status_engine import IResultStatusEngine
from interfaces.worker_coordination import IWorkerCoordinationEngine

logger = logging.getLogger("FailureRecoveryEngine")
if not logger.handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [E3] %(message)s")


class MalformedEventError(Exception):
    """Raised when an incoming event fails validation."""
    pass


class DownstreamExecutionError(Exception):
    """Raised when communication with E1 or E4 fails after bounded retries."""
    pass


class FailureRecoveryEngine:
    """
    Engine 3: Failure Recovery Engine.
    
    Coordinates the recovery of failed tasks and worker crashes without
    violating the responsibilities of E1 (queue), E2 (workers), or E4 (status).
    """

    def __init__(
        self,
        queue_engine: IQueueDispatchEngine,
        status_engine: IResultStatusEngine,
        worker_engine: Optional[IWorkerCoordinationEngine] = None,
        config: Optional[RecoveryConfig] = None,
        clock: Optional[Clock] = None,
        store: Optional[RecoveryStore] = None,
        metrics: Optional[RecoveryMetrics] = None,
    ):
        self.e1 = queue_engine
        self.e4 = status_engine
        self.e2 = worker_engine
        self.config = config or RecoveryConfig()
        self.clock = clock or SystemClock()
        self.store = store or RecoveryStore(self.config.sqlite_db_path or ":memory:")
        self.metrics = metrics or RecoveryMetrics()
        self.policy = RetryPolicy(self.config)

        # Auto-subscribe to E2 if provided
        if self.e2 is not None:
            self.e2.subscribe_worker_unavailable(self.handle_worker_unavailable)

    def _execute_with_retry(self, action_name: str, fn: Callable[[], Any]) -> Any:
        """
        Executes a downstream call with bounded retry logic and metric recording.
        Protects against transient network / database glitches in E1 / E4.
        """
        attempts = 0
        max_attempts = self.config.downstream_max_retries
        last_exc: Optional[Exception] = None

        while attempts < max_attempts:
            attempts += 1
            try:
                result = fn()
                self.metrics.record_downstream_call(action_name, success=True)
                return result
            except Exception as exc:
                last_exc = exc
                self.metrics.record_downstream_retry()
                logger.warning(
                    "Downstream call '%s' failed on attempt %d/%d: %s",
                    action_name,
                    attempts,
                    max_attempts,
                    exc,
                )
                if attempts < max_attempts:
                    self.clock.sleep(self.config.downstream_retry_delay_seconds)

        self.metrics.record_downstream_call(action_name, success=False)
        raise DownstreamExecutionError(
            f"Downstream call '{action_name}' failed after {max_attempts} attempts: {last_exc}"
        ) from last_exc

    # -------------------------------------------------------------------------
    # Input A: Task Attempt Failed
    # -------------------------------------------------------------------------

    def handle_task_attempt_failed(
        self,
        event_input: Union[TaskAttemptFailedEvent, Dict[str, Any]],
    ) -> RecoveryAuditRecord:
        """
        Processes an execution attempt failure event.
        
        Workflow:
          1. Validate event schema
          2. Check event deduplication
          3. Verify latest status from E4 (check completed / terminal)
          4. Evaluate RetryPolicy (attempt count, backoff, retryability)
          5. Requeue via E1 (if eligible) with idempotency key
          6. Update task status in E4
          7. Record durable audit outcome
        """
        # Step 1: Validate Event
        self.metrics.record_event_received("task.attempt_failed")
        try:
            if isinstance(event_input, dict):
                event = TaskAttemptFailedEvent(**event_input)
            else:
                event = event_input
        except (ValidationError, Exception) as val_err:
            self.metrics.record_malformed_event()
            logger.error("Rejected malformed task.attempt_failed event: %s", val_err)
            raise MalformedEventError(f"Invalid task.attempt_failed payload: {val_err}") from val_err

        logger.info(
            "Processing task.attempt_failed: task_id=%s, attempt=%d, code=%s, event_id=%s",
            event.task_id,
            event.attempt_number,
            event.failure.code,
            event.event_id,
        )

        # Step 2: Prevent duplicate event processing by event_id
        is_new_event = self.store.register_event(
            event_id=event.event_id,
            event_type=event.event_type,
            task_id=event.task_id,
            worker_id=event.worker_id,
        )
        if not is_new_event:
            logger.warning("Duplicate event received: event_id=%s. Skipping.", event.event_id)
            self.metrics.record_outcome(RecoveryOutcomeType.DUPLICATE_EVENT.value)
            return RecoveryAuditRecord(
                recovery_id=f"dup-{event.event_id}",
                task_id=event.task_id,
                outcome=RecoveryOutcomeType.DUPLICATE_EVENT,
                failed_attempt=event.attempt_number,
                reason=f"DUPLICATE_EVENT: event_id '{event.event_id}' was already processed",
                recorded_at=self.clock.now(),
                correlation_id=event.correlation_id,
            )

        # Step 2b: Formulate logical recovery dedup key & idempotency key
        # As per Section 5 Step 2: task_id + failed_attempt_number + failure_reason
        dedup_key = f"{event.task_id}:{event.attempt_number}:{event.failure.code}"
        idempotency_key = f"recover-{event.task_id}-attempt-{event.attempt_number}"
        recovery_id = f"rec-{uuid.uuid4().hex[:12]}"

        # Acquire durable recovery lock
        lock_acquired, existing_rec = self.store.acquire_recovery_lock(
            recovery_id=recovery_id,
            dedup_key=dedup_key,
            event_id=event.event_id,
            task_id=event.task_id,
            failed_attempt=event.attempt_number,
            idempotency_key=idempotency_key,
            reason=event.failure.code,
            correlation_id=event.correlation_id,
        )

        if not lock_acquired and existing_rec is not None:
            logger.warning(
                "Duplicate recovery action detected for dedup_key=%s (existing recovery=%s)",
                dedup_key,
                existing_rec.recovery_id,
            )
            self.metrics.record_outcome(RecoveryOutcomeType.DUPLICATE_EVENT.value)
            return RecoveryAuditRecord(
                recovery_id=f"dup-{recovery_id}",
                task_id=event.task_id,
                outcome=RecoveryOutcomeType.DUPLICATE_EVENT,
                failed_attempt=event.attempt_number,
                reason=f"DUPLICATE_EVENT: recovery already processed by {existing_rec.recovery_id}",
                recorded_at=self.clock.now(),
                correlation_id=event.correlation_id,
                idempotency_key=idempotency_key,
                details={"original_recovery_id": existing_rec.recovery_id},
            )

        # Step 3 & 8: Verify authoritative state from E4 to guard against race conditions
        task_snapshot: Optional[TaskSnapshot] = None
        try:
            task_snapshot = self.e4.get_task_status(event.task_id)
        except Exception as e:
            logger.warning("Could not query snapshot from E4: %s", e)

        if task_snapshot is not None:
            if task_snapshot.status == TaskStatus.COMPLETED:
                logger.info(
                    "Task %s is already marked COMPLETED in E4. Aborting recovery.",
                    event.task_id,
                )
                self.metrics.record_outcome(RecoveryOutcomeType.ALREADY_COMPLETED.value)
                return self.store.commit_recovery(
                    recovery_id=recovery_id,
                    outcome=RecoveryOutcomeType.ALREADY_COMPLETED,
                    next_attempt=None,
                    reason=f"Task {event.task_id} is already completed in authoritative store",
                    details={"task_status": task_snapshot.status.value},
                )

        # Record failure attempt in E4 history
        try:
            self._execute_with_retry(
                "e4_record_failure_attempt",
                lambda: self.e4.record_failure_attempt(
                    task_id=event.task_id,
                    attempt_number=event.attempt_number,
                    failure=event.failure,
                ),
            )
        except Exception as err:
            logger.warning("Failed to record attempt in E4 history: %s", err)

        # Step 4 & 5: Evaluate Retry Policy & Backoff
        now = self.clock.now()
        decision: RetryDecision = self.policy.evaluate(
            failed_attempt_number=event.attempt_number,
            failure=event.failure,
            now=now,
        )

        # Step 6: If retryable -> Requeue via E1 and update E4 status to WAITING
        if decision.should_retry:
            requeue_req = RequeueRequest(
                task_id=event.task_id,
                attempt_number=decision.next_attempt,  # type: ignore
                available_at=decision.available_at,  # type: ignore
                reason=event.failure.code,
                idempotency_key=idempotency_key,
                correlation_id=event.correlation_id,
            )

            try:
                # Dispatch requeue request to E1
                requeue_resp = self._execute_with_retry(
                    "e1_requeue_task",
                    lambda: self.e1.requeue_task(requeue_req),
                )
                if not requeue_resp.success:
                    raise DownstreamExecutionError(
                        f"E1 rejected requeue for task {event.task_id}: {requeue_resp.error_message}"
                    )

                # Step 6.5: Ask E4 to update status to WAITING
                status_update = TaskStatusUpdateRequest(
                    task_id=event.task_id,
                    status=TaskStatus.WAITING,
                    current_attempt=decision.next_attempt,  # type: ignore
                    terminal=False,
                    recovery_reason=event.failure.code,
                    last_recovery_at=now,
                    failure_details=event.failure.model_dump(),
                )
                self._execute_with_retry(
                    "e4_update_task_status",
                    lambda: self.e4.update_task_status(status_update),
                )

                # Commit successful requeue outcome
                outcome = RecoveryOutcomeType.REQUEUED
                self.metrics.record_outcome(outcome.value)
                audit_record = self.store.commit_recovery(
                    recovery_id=recovery_id,
                    outcome=outcome,
                    next_attempt=decision.next_attempt,
                    reason=decision.reason,
                    details={
                        "requeued": True,
                        "delay_seconds": decision.delay_seconds,
                        "available_at": decision.available_at.isoformat() if decision.available_at else None,
                        "idempotency_key": idempotency_key,
                    },
                )
                logger.info(
                    "Task %s successfully recovered and requeued for attempt %d (available in %.2fs)",
                    event.task_id,
                    decision.next_attempt,
                    decision.delay_seconds,
                )
                return audit_record

            except Exception as downstream_err:
                logger.error("Downstream recovery execution failed for %s: %s", event.task_id, downstream_err)
                self.metrics.record_outcome(RecoveryOutcomeType.RECOVERY_ERROR.value)
                return self.store.commit_recovery(
                    recovery_id=recovery_id,
                    outcome=RecoveryOutcomeType.RECOVERY_ERROR,
                    next_attempt=decision.next_attempt,
                    reason=f"DOWNSTREAM_ERROR: {downstream_err}",
                    details={"error": str(downstream_err)},
                )

        # Step 7: Handle Exhausted Retries / Non-Retryable Error -> Terminal FAILED
        else:
            try:
                # Ask E4 to update status to FAILED (terminal)
                status_update = TaskStatusUpdateRequest(
                    task_id=event.task_id,
                    status=TaskStatus.FAILED,
                    current_attempt=event.attempt_number,
                    terminal=True,
                    recovery_reason=decision.reason,
                    last_recovery_at=now,
                    failure_details=event.failure.model_dump(),
                )
                self._execute_with_retry(
                    "e4_update_task_status",
                    lambda: self.e4.update_task_status(status_update),
                )
            except Exception as err:
                logger.warning("Failed to set terminal FAILED status in E4 for %s: %s", event.task_id, err)

            outcome = RecoveryOutcomeType.TERMINAL_FAILURE
            self.metrics.record_outcome(outcome.value)
            audit_record = self.store.commit_recovery(
                recovery_id=recovery_id,
                outcome=outcome,
                next_attempt=None,
                reason=decision.reason,
                details={
                    "terminal": True,
                    "final_attempt": event.attempt_number,
                    "failure_code": event.failure.code,
                },
            )
            logger.info("Task %s reached terminal failure: %s", event.task_id, decision.reason)
            return audit_record

    # -------------------------------------------------------------------------
    # Input B: Worker Became Unavailable
    # -------------------------------------------------------------------------

    def handle_worker_unavailable(
        self,
        event_input: Union[WorkerUnavailableEvent, Dict[str, Any]],
    ) -> List[RecoveryAuditRecord]:
        """
        Processes a notification from E2 that a worker node has become unavailable.
        
        Workflow:
          1. Validate event schema
          2. Check event deduplication
          3. Query E1 for all active tasks assigned to the failed worker
          4. For each task:
             - Check latest status from E4 (skip completed or terminal)
             - Generate synthetic failure event (WORKER_CRASH)
             - Execute recovery workflow
        """
        self.metrics.record_event_received("worker.unavailable")
        try:
            if isinstance(event_input, dict):
                event = WorkerUnavailableEvent(**event_input)
            else:
                event = event_input
        except (ValidationError, Exception) as val_err:
            self.metrics.record_malformed_event()
            logger.error("Rejected malformed worker.unavailable event: %s", val_err)
            raise MalformedEventError(f"Invalid worker.unavailable payload: {val_err}") from val_err

        logger.info(
            "Processing worker.unavailable: worker_id=%s, reason=%s, event_id=%s",
            event.worker_id,
            event.reason,
            event.event_id,
        )

        # Check event deduplication
        is_new_event = self.store.register_event(
            event_id=event.event_id,
            event_type=event.event_type,
            worker_id=event.worker_id,
        )
        if not is_new_event:
            logger.warning("Duplicate worker.unavailable event: %s", event.event_id)
            self.metrics.record_outcome(RecoveryOutcomeType.DUPLICATE_EVENT.value)
            return [
                RecoveryAuditRecord(
                    recovery_id=f"dup-{event.event_id}",
                    task_id=f"worker-{event.worker_id}",
                    outcome=RecoveryOutcomeType.DUPLICATE_EVENT,
                    failed_attempt=1,
                    reason=f"DUPLICATE_EVENT: worker event '{event.event_id}' already processed",
                    recorded_at=self.clock.now(),
                    correlation_id=event.correlation_id,
                )
            ]

        # Query E1 for active/unfinished tasks assigned to this worker
        try:
            active_tasks: List[ActiveWorkerTask] = self._execute_with_retry(
                "e1_get_active_tasks_for_worker",
                lambda: self.e1.get_active_tasks_for_worker(event.worker_id),
            )
        except Exception as err:
            logger.error("Failed to fetch active tasks from E1 for worker %s: %s", event.worker_id, err)
            return []

        logger.info("Found %d active tasks assigned to worker %s", len(active_tasks), event.worker_id)
        recovery_results: List[RecoveryAuditRecord] = []

        for task in active_tasks:
            # Check latest state in E4
            task_snapshot = self.e4.get_task_status(task.task_id)
            if task_snapshot is not None:
                if task_snapshot.status == TaskStatus.COMPLETED:
                    logger.info("Skipping task %s: already completed.", task.task_id)
                    rec = RecoveryAuditRecord(
                        recovery_id=f"skip-completed-{task.task_id}",
                        task_id=task.task_id,
                        outcome=RecoveryOutcomeType.ALREADY_COMPLETED,
                        failed_attempt=task.attempt_number,
                        reason="Task already completed before worker failure detected",
                        recorded_at=self.clock.now(),
                        correlation_id=event.correlation_id,
                    )
                    self.metrics.record_outcome(RecoveryOutcomeType.ALREADY_COMPLETED.value)
                    recovery_results.append(rec)
                    continue

                if task_snapshot.status == TaskStatus.FAILED:
                    logger.info("Skipping task %s: already failed.", task.task_id)
                    rec = RecoveryAuditRecord(
                        recovery_id=f"skip-failed-{task.task_id}",
                        task_id=task.task_id,
                        outcome=RecoveryOutcomeType.SKIPPED_INELIGIBLE,
                        failed_attempt=task.attempt_number,
                        reason="Task already terminally failed",
                        recorded_at=self.clock.now(),
                        correlation_id=event.correlation_id,
                    )
                    self.metrics.record_outcome(RecoveryOutcomeType.SKIPPED_INELIGIBLE.value)
                    recovery_results.append(rec)
                    continue

            # Synthesize task attempt failure event caused by worker crash
            attempt_failed_event = TaskAttemptFailedEvent(
                event_id=f"evt-crash-{event.worker_id}-{task.task_id}-{task.attempt_number}",
                event_type="task.attempt_failed",
                occurred_at=event.occurred_at,
                task_id=task.task_id,
                worker_id=event.worker_id,
                assignment_id=task.assignment_id,
                attempt_number=task.attempt_number,
                failure=FailureDetails(
                    code="WORKER_CRASH",
                    message=f"Worker {event.worker_id} crashed or lost heartbeat ({event.reason})",
                    retryable=True,
                ),
                correlation_id=event.correlation_id or f"corr-worker-{event.worker_id}",
            )

            record = self.handle_task_attempt_failed(attempt_failed_event)
            recovery_results.append(record)

        return recovery_results

    # -------------------------------------------------------------------------
    # Generic Event Router
    # -------------------------------------------------------------------------

    def handle_raw_event(self, raw_data: Dict[str, Any]) -> Any:
        """Dispatches an untyped dict payload to the appropriate event handler."""
        if not isinstance(raw_data, dict):
            self.metrics.record_malformed_event()
            raise MalformedEventError("Event must be a JSON object / dict")

        event_type = raw_data.get("event_type")
        if event_type == "task.attempt_failed":
            return self.handle_task_attempt_failed(raw_data)
        elif event_type == "worker.unavailable":
            return self.handle_worker_unavailable(raw_data)
        else:
            self.metrics.record_malformed_event()
            raise MalformedEventError(f"Unsupported event_type: {event_type}")

    # -------------------------------------------------------------------------
    # Crash Recovery & Startup Reconciliation
    # -------------------------------------------------------------------------

    def resume_pending_recoveries(self) -> int:
        """
        Invoked on process startup to resume or reconcile any recoveries
        that were left in 'PENDING' state due to an unexpected process crash.
        """
        pending = self.store.get_pending_recoveries()
        if not pending:
            return 0

        logger.info("Found %d pending recovery operations from previous crash. Resuming...", len(pending))
        resumed_count = 0
        for rec in pending:
            task_id = rec["task_id"]
            failed_attempt = rec["failed_attempt"]
            rec_id = rec["recovery_id"]

            # Reconcile with E4
            snapshot = self.e4.get_task_status(task_id)
            if snapshot and snapshot.status == TaskStatus.COMPLETED:
                self.store.commit_recovery(
                    recovery_id=rec_id,
                    outcome=RecoveryOutcomeType.ALREADY_COMPLETED,
                    next_attempt=None,
                    reason="Reconciled on startup: task was already completed",
                )
            else:
                # Mark as recovered / committed
                self.store.commit_recovery(
                    recovery_id=rec_id,
                    outcome=RecoveryOutcomeType.RETRY_SCHEDULED,
                    next_attempt=failed_attempt + 1,
                    reason="Reconciled on startup: recovered from interrupted crash state",
                )
            resumed_count += 1

        return resumed_count
