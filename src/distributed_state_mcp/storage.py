"""Atomic transactional storage engine using SQLite WAL mode, JSONL audit journaling, and idempotency guarantees."""

from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from distributed_state_mcp.models import (
    AgentCheckpoint,
    JournalEntry,
    SessionState,
    SessionStatus,
    StepExecution,
)


class StateStore:
    """Thread-safe, process-safe SQLite WAL store with session-level locking, JSONL audit log, and idempotency keys."""

    def __init__(self, db_path: str | Path = ":memory:", journal_path: Optional[str | Path] = None):
        self.db_path = str(db_path)
        self.journal_path = Path(journal_path) if journal_path else None
        if self.journal_path:
            self.journal_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        # Enable WAL mode and synchronous=NORMAL for high concurrency without data loss
        if self.db_path != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def _init_db(self) -> None:
        with self._get_connection() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    current_step INTEGER NOT NULL DEFAULT 0,
                    total_steps INTEGER NOT NULL DEFAULT 0,
                    state_tree TEXT NOT NULL,
                    worker_lock_id TEXT,
                    lock_expires_at REAL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS checkpoints (
                    checkpoint_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    step_index INTEGER NOT NULL,
                    idempotency_key TEXT UNIQUE,
                    state_payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    worker_id TEXT,
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS step_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id TEXT NOT NULL,
                    step_id INTEGER NOT NULL,
                    step_name TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE,
                    status TEXT NOT NULL,
                    input_payload TEXT NOT NULL,
                    output_payload TEXT,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    error_message TEXT,
                    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS committed_effects (
                    idempotency_key TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    step_id INTEGER NOT NULL,
                    effect_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    committed_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status);
                CREATE INDEX IF NOT EXISTS idx_checkpoints_session ON checkpoints(session_id, step_index);
                CREATE INDEX IF NOT EXISTS idx_step_logs_session ON step_logs(session_id, step_id);
                """
            )

    def write_journal(self, entry: JournalEntry) -> None:
        """Appends an event entry to the JSONL audit journal."""
        if not self.journal_path:
            return
        with open(self.journal_path, "a", encoding="utf-8") as f:
            f.write(entry.model_dump_json() + "\n")

    def read_journal(self, session_id: Optional[str] = None) -> List[JournalEntry]:
        """Reads and parses journal entries, optionally filtered by session_id."""
        if not self.journal_path or not self.journal_path.exists():
            return []
        entries: List[JournalEntry] = []
        with open(self.journal_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    e = JournalEntry.model_validate_json(line)
                    if session_id is None or e.session_id == session_id:
                        entries.append(e)
                except Exception:
                    pass
        return entries

    def is_effect_committed(self, idempotency_key: str) -> bool:
        """Checks if a side effect has already been executed/committed to prevent duplicates."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT 1 FROM committed_effects WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            return row is not None

    def record_committed_effect(
        self,
        idempotency_key: str,
        session_id: str,
        step_id: int,
        effect_type: str,
        payload: Dict[str, Any],
    ) -> bool:
        """Records a committed side effect atomically. Returns True if new, False if duplicate."""
        now = datetime.now(timezone.utc).isoformat()
        with self._get_connection() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO committed_effects (idempotency_key, session_id, step_id, effect_type, payload, committed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (idempotency_key, session_id, step_id, effect_type, json.dumps(payload), now),
                )
                self.write_journal(
                    JournalEntry(
                        entry_id=f"eff_{idempotency_key}_{int(time.time()*1000)}",
                        session_id=session_id,
                        step_id=step_id,
                        event_type="SIDE_EFFECT_COMMITTED",
                        idempotency_key=idempotency_key,
                        payload=payload,
                        timestamp=now,
                    )
                )
                return True
            except sqlite3.IntegrityError:
                return False

    def create_session(
        self,
        session_id: str,
        total_steps: int = 5,
        initial_state: Optional[Dict[str, Any]] = None,
    ) -> SessionState:
        now = datetime.now(timezone.utc).isoformat()
        state_tree = initial_state or {}
        state_json = json.dumps(state_tree)

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO sessions (session_id, status, current_step, total_steps, state_tree, created_at, updated_at)
                VALUES (?, ?, 0, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    status=excluded.status,
                    total_steps=excluded.total_steps,
                    state_tree=excluded.state_tree,
                    updated_at=excluded.updated_at
                """,
                (session_id, SessionStatus.IDLE.value, total_steps, state_json, now, now),
            )
            # Baseline checkpoint 0
            base_chk_id = f"{session_id}_chk_0"
            conn.execute(
                """
                INSERT INTO checkpoints (checkpoint_id, session_id, step_index, idempotency_key, state_payload, status, created_at)
                VALUES (?, ?, 0, ?, ?, ?, ?)
                ON CONFLICT(checkpoint_id) DO NOTHING
                """,
                (base_chk_id, session_id, f"idem_{base_chk_id}", state_json, SessionStatus.CHECKPOINTED.value, now),
            )

        self.write_journal(
            JournalEntry(
                entry_id=f"sess_init_{session_id}",
                session_id=session_id,
                step_id=0,
                event_type="SESSION_CREATED",
                payload={"total_steps": total_steps, "initial_state": state_tree},
                timestamp=now,
            )
        )
        return self.get_session(session_id)  # type: ignore

    def acquire_lock(self, session_id: str, worker_id: str, lease_seconds: float = 15.0) -> bool:
        """Acquires an exclusive deterministic lease on a session for a given worker."""
        now_ts = time.time()
        new_expires_at = now_ts + lease_seconds
        now_iso = datetime.now(timezone.utc).isoformat()

        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                UPDATE sessions
                SET worker_lock_id = ?,
                    lock_expires_at = ?,
                    status = ?,
                    updated_at = ?
                WHERE session_id = ?
                  AND (worker_lock_id IS NULL 
                       OR worker_lock_id = ? 
                       OR lock_expires_at < ?)
                """,
                (worker_id, new_expires_at, SessionStatus.RUNNING.value, now_iso, session_id, worker_id, now_ts),
            )
            return cursor.rowcount > 0

    def release_lock(self, session_id: str, worker_id: str) -> bool:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                UPDATE sessions
                SET worker_lock_id = NULL,
                    lock_expires_at = NULL,
                    updated_at = ?
                WHERE session_id = ? AND worker_lock_id = ?
                """,
                (now_iso, session_id, worker_id),
            )
            return cursor.rowcount > 0

    def save_checkpoint(
        self,
        session_id: str,
        step_index: int,
        state_payload: Dict[str, Any],
        worker_id: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> AgentCheckpoint:
        """Saves an atomic state checkpoint and advances the session step counter."""
        now = datetime.now(timezone.utc).isoformat()
        key = idempotency_key or f"{session_id}_step_{step_index}"
        checkpoint_id = f"{session_id}_chk_{step_index}_{int(time.time()*1000)}"
        payload_json = json.dumps(state_payload)

        with self._get_connection() as conn:
            # Check if this idempotency key was already saved
            existing = conn.execute(
                "SELECT * FROM checkpoints WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if existing:
                return AgentCheckpoint(
                    session_id=existing["session_id"],
                    checkpoint_id=existing["checkpoint_id"],
                    step_index=existing["step_index"],
                    idempotency_key=existing["idempotency_key"],
                    state_payload=json.loads(existing["state_payload"]),
                    status=SessionStatus(existing["status"]),
                    created_at=existing["created_at"],
                    worker_id=existing["worker_id"],
                )

            # Insert checkpoint
            conn.execute(
                """
                INSERT INTO checkpoints (checkpoint_id, session_id, step_index, idempotency_key, state_payload, status, created_at, worker_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (checkpoint_id, session_id, step_index, key, payload_json, SessionStatus.CHECKPOINTED.value, now, worker_id),
            )
            # Update session state tree
            conn.execute(
                """
                UPDATE sessions
                SET current_step = ?,
                    state_tree = ?,
                    status = ?,
                    updated_at = ?
                WHERE session_id = ?
                """,
                (step_index, payload_json, SessionStatus.CHECKPOINTED.value, now, session_id),
            )

        self.write_journal(
            JournalEntry(
                entry_id=checkpoint_id,
                session_id=session_id,
                step_id=step_index,
                event_type="CHECKPOINT_SAVED",
                idempotency_key=key,
                payload=state_payload,
                timestamp=now,
            )
        )

        return AgentCheckpoint(
            session_id=session_id,
            checkpoint_id=checkpoint_id,
            step_index=step_index,
            idempotency_key=key,
            state_payload=state_payload,
            status=SessionStatus.CHECKPOINTED,
            created_at=now,
            worker_id=worker_id,
        )

    def log_step(
        self,
        session_id: str,
        step: StepExecution,
    ) -> None:
        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO step_logs (session_id, step_id, step_name, idempotency_key, status, input_payload, output_payload, started_at, completed_at, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(idempotency_key) DO UPDATE SET
                    status=excluded.status,
                    output_payload=excluded.output_payload,
                    completed_at=excluded.completed_at,
                    error_message=excluded.error_message
                """,
                (
                    session_id,
                    step.step_id,
                    step.step_name,
                    step.idempotency_key or f"{session_id}_log_{step.step_id}",
                    step.status,
                    json.dumps(step.input_payload),
                    json.dumps(step.output_payload) if step.output_payload else None,
                    step.started_at,
                    step.completed_at,
                    step.error_message,
                ),
            )

    def get_session(self, session_id: str) -> Optional[SessionState]:
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if not row:
                return None

            logs_rows = conn.execute(
                "SELECT * FROM step_logs WHERE session_id = ? ORDER BY step_id ASC", (session_id,)
            ).fetchall()

            steps = [
                StepExecution(
                    step_id=r["step_id"],
                    step_name=r["step_name"],
                    status=r["status"],
                    idempotency_key=r["idempotency_key"],
                    input_payload=json.loads(r["input_payload"]),
                    output_payload=json.loads(r["output_payload"]) if r["output_payload"] else None,
                    started_at=r["started_at"],
                    completed_at=r["completed_at"],
                    error_message=r["error_message"],
                )
                for r in logs_rows
            ]

            return SessionState(
                session_id=row["session_id"],
                status=SessionStatus(row["status"]),
                current_step=row["current_step"],
                total_steps=row["total_steps"],
                state_tree=json.loads(row["state_tree"]),
                steps_history=steps,
                worker_lock_id=row["worker_lock_id"],
                lock_expires_at=row["lock_expires_at"],
                created_at=row["created_at"],
                updated_at=row["updated_at"],
            )

    def get_latest_checkpoint(self, session_id: str) -> Optional[AgentCheckpoint]:
        with self._get_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM checkpoints
                WHERE session_id = ?
                ORDER BY step_index DESC, created_at DESC
                LIMIT 1
                """,
                (session_id,),
            ).fetchone()

            if not row:
                return None

            return AgentCheckpoint(
                session_id=row["session_id"],
                checkpoint_id=row["checkpoint_id"],
                step_index=row["step_index"],
                idempotency_key=row["idempotency_key"],
                state_payload=json.loads(row["state_payload"]),
                status=SessionStatus(row["status"]),
                created_at=row["created_at"],
                worker_id=row["worker_id"],
            )

    def reconcile_state(self, session_id: str) -> Dict[str, Any]:
        """Reconciles the state tree by replaying valid committed checkpoints and effects."""
        with self._get_connection() as conn:
            chk_rows = conn.execute(
                """
                SELECT step_index, state_payload FROM checkpoints
                WHERE session_id = ?
                ORDER BY step_index ASC
                """,
                (session_id,),
            ).fetchall()

            eff_rows = conn.execute(
                """
                SELECT idempotency_key, effect_type, payload FROM committed_effects
                WHERE session_id = ?
                ORDER BY committed_at ASC
                """,
                (session_id,),
            ).fetchall()

        latest_tree = {}
        for r in chk_rows:
            latest_tree.update(json.loads(r["state_payload"]))

        return {
            "session_id": session_id,
            "checkpoints_count": len(chk_rows),
            "committed_effects_count": len(eff_rows),
            "reconciled_state_tree": latest_tree,
        }

    def list_stale_sessions(self, timeout_seconds: float = 30.0) -> List[str]:
        now_ts = time.time()
        with self._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT session_id FROM sessions
                WHERE status = ? 
                  AND (lock_expires_at < ? OR lock_expires_at IS NULL)
                """,
                (SessionStatus.RUNNING.value, now_ts),
            ).fetchall()
            return [r["session_id"] for r in rows]

    def purge_expired_sessions(self, max_age_seconds: float = 86400.0) -> int:
        now_ts = time.time()
        cutoff_iso = datetime.fromtimestamp(now_ts - max_age_seconds, timezone.utc).isoformat()
        with self._get_connection() as conn:
            cursor = conn.execute(
                "DELETE FROM sessions WHERE updated_at < ? AND status IN (?, ?)",
                (cutoff_iso, SessionStatus.COMPLETED.value, SessionStatus.FAILED.value),
            )
            return cursor.rowcount
