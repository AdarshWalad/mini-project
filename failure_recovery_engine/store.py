"""
Durable recovery and deduplication store backed by SQLite.
Guarantees deduplication, idempotent processing, crash resilience, and audit trail persistence.
"""

import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from failure_recovery_engine.models import RecoveryAuditRecord, RecoveryOutcomeType


class RecoveryStore:
    """
    Thread-safe, durable recovery store using SQLite.
    Prevents duplicate recovery processing and ensures recovery records survive process restarts.
    """

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._lock = threading.Lock()
        # Maintain a persistent connection for this store instance
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        """Initialize database schema with WAL mode and necessary constraints."""
        with self._lock:
            with self._conn:
                if self.db_path != ":memory:":
                    self._conn.execute("PRAGMA journal_mode=WAL;")
                self._conn.execute("PRAGMA foreign_keys=ON;")

                # Table for tracking received event IDs to prevent duplicate processing
                self._conn.execute("""
                    CREATE TABLE IF NOT EXISTS processed_events (
                        event_id TEXT PRIMARY KEY,
                        event_type TEXT NOT NULL,
                        task_id TEXT,
                        worker_id TEXT,
                        received_at TEXT NOT NULL
                    )
                """)

                # Table for durable recovery attempts and deduplication by logical key
                self._conn.execute("""
                    CREATE TABLE IF NOT EXISTS recovery_records (
                        recovery_id TEXT PRIMARY KEY,
                        dedup_key TEXT UNIQUE NOT NULL,
                        event_id TEXT,
                        task_id TEXT NOT NULL,
                        failed_attempt INTEGER NOT NULL,
                        next_attempt INTEGER,
                        outcome TEXT NOT NULL,
                        state TEXT NOT NULL,
                        reason TEXT NOT NULL,
                        idempotency_key TEXT,
                        correlation_id TEXT,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        details_json TEXT
                    )
                """)

                self._conn.execute("CREATE INDEX IF NOT EXISTS idx_rec_task ON recovery_records(task_id);")
                self._conn.execute("CREATE INDEX IF NOT EXISTS idx_rec_state ON recovery_records(state);")

    def close(self) -> None:
        """Closes the underlying SQLite connection."""
        with self._lock:
            if self._conn:
                self._conn.close()

    def is_event_processed(self, event_id: str) -> bool:
        """Check if an event ID has already been recorded."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,))
            return cur.fetchone() is not None

    def register_event(
        self,
        event_id: str,
        event_type: str,
        task_id: Optional[str] = None,
        worker_id: Optional[str] = None,
    ) -> bool:
        """
        Record that an event was received.
        Returns True if newly registered, False if duplicate event_id.
        """
        now_str = datetime.now(timezone.utc).isoformat()
        with self._lock:
            with self._conn:
                cur = self._conn.cursor()
                cur.execute(
                    """
                    INSERT INTO processed_events (event_id, event_type, task_id, worker_id, received_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(event_id) DO NOTHING
                    """,
                    (event_id, event_type, task_id, worker_id, now_str),
                )
                return cur.rowcount > 0

    def acquire_recovery_lock(
        self,
        recovery_id: str,
        dedup_key: str,
        event_id: str,
        task_id: str,
        failed_attempt: int,
        idempotency_key: str,
        reason: str,
        correlation_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[RecoveryAuditRecord]]:
        """
        Atomically attempts to initiate a recovery process for a given dedup_key.
        
        Returns:
            (True, None) if lock was successfully acquired (first to process).
            (False, existing_record) if a recovery with this dedup_key already exists.
        """
        now = datetime.now(timezone.utc)
        now_str = now.isoformat()

        with self._lock:
            try:
                with self._conn:
                    cur = self._conn.cursor()
                    # Check existing first
                    cur.execute("SELECT * FROM recovery_records WHERE dedup_key = ?", (dedup_key,))
                    row = cur.fetchone()
                    if row is not None:
                        # Conflict - duplicate recovery action detected!
                        existing = self._row_to_record(row)
                        return False, existing

                    # Insert PENDING record
                    cur.execute(
                        """
                        INSERT INTO recovery_records (
                            recovery_id, dedup_key, event_id, task_id, failed_attempt,
                            next_attempt, outcome, state, reason, idempotency_key,
                            correlation_id, created_at, updated_at, details_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            recovery_id,
                            dedup_key,
                            event_id,
                            task_id,
                            failed_attempt,
                            None,
                            RecoveryOutcomeType.DUPLICATE_EVENT.value,
                            "PENDING",
                            reason,
                            idempotency_key,
                            correlation_id,
                            now_str,
                            now_str,
                            json.dumps({}),
                        ),
                    )
                    return True, None
            except sqlite3.IntegrityError:
                # Concurrent race condition caught by UNIQUE constraint
                cur = self._conn.cursor()
                cur.execute("SELECT * FROM recovery_records WHERE dedup_key = ?", (dedup_key,))
                row = cur.fetchone()
                existing = self._row_to_record(row) if row else None
                return False, existing

    def commit_recovery(
        self,
        recovery_id: str,
        outcome: RecoveryOutcomeType,
        next_attempt: Optional[int],
        reason: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> RecoveryAuditRecord:
        """Commits the final decision and outcome of the recovery process."""
        now = datetime.now(timezone.utc)
        now_str = now.isoformat()
        details_str = json.dumps(details or {})

        with self._lock:
            with self._conn:
                cur = self._conn.cursor()
                cur.execute(
                    """
                    UPDATE recovery_records
                    SET outcome = ?,
                        state = 'COMPLETED',
                        next_attempt = ?,
                        reason = ?,
                        updated_at = ?,
                        details_json = ?
                    WHERE recovery_id = ?
                    """,
                    (outcome.value, next_attempt, reason, now_str, details_str, recovery_id),
                )

                cur.execute("SELECT * FROM recovery_records WHERE recovery_id = ?", (recovery_id,))
                row = cur.fetchone()
                if row is None:
                    raise ValueError(f"Recovery record not found: {recovery_id}")
                return self._row_to_record(row)

    def get_recovery_by_id(self, recovery_id: str) -> Optional[RecoveryAuditRecord]:
        """Fetch audit record by recovery_id."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("SELECT * FROM recovery_records WHERE recovery_id = ?", (recovery_id,))
            row = cur.fetchone()
            return self._row_to_record(row) if row else None

    def get_recoveries_for_task(self, task_id: str) -> List[RecoveryAuditRecord]:
        """Fetch all recovery audit records for a given task."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute(
                "SELECT * FROM recovery_records WHERE task_id = ? ORDER BY created_at ASC",
                (task_id,),
            )
            return [self._row_to_record(row) for row in cur.fetchall()]

    def get_pending_recoveries(self) -> List[Dict[str, Any]]:
        """Fetch recoveries that were interrupted (state='PENDING') for restart recovery."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("SELECT * FROM recovery_records WHERE state = 'PENDING'")
            return [dict(row) for row in cur.fetchall()]

    def get_all_records(self) -> List[RecoveryAuditRecord]:
        """Fetch all recovery records."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("SELECT * FROM recovery_records ORDER BY created_at ASC")
            return [self._row_to_record(row) for row in cur.fetchall()]

    def _row_to_record(self, row: sqlite3.Row) -> RecoveryAuditRecord:
        details = {}
        if row["details_json"]:
            try:
                details = json.loads(row["details_json"])
            except Exception:
                pass

        return RecoveryAuditRecord(
            recovery_id=row["recovery_id"],
            task_id=row["task_id"],
            outcome=RecoveryOutcomeType(row["outcome"]),
            failed_attempt=row["failed_attempt"],
            next_attempt=row["next_attempt"],
            reason=row["reason"],
            recorded_at=datetime.fromisoformat(row["updated_at"]),
            correlation_id=row["correlation_id"],
            idempotency_key=row["idempotency_key"],
            details=details,
        )
