"""Self-healing loop engine: event-driven crash recovery, idempotency check, and state reconciliation."""

from __future__ import annotations

import json
import logging
from typing import Any, Callable, Dict, Optional

from distributed_state_mcp.models import JournalEntry, SessionState, SessionStatus, StepExecution
from distributed_state_mcp.storage import StateStore

logger = logging.getLogger("distributed_state_mcp.healer")


class SelfHealingLoop:
    """Supervises multi-step agent workflows with automatic crash recovery and side-effect idempotency."""

    def __init__(self, store: StateStore, worker_id: str = "worker_default"):
        self.store = store
        self.worker_id = worker_id

    def recover_session(self, session_id: str) -> Optional[SessionState]:
        """Recovers an interrupted or crashed session from its last valid checkpoint."""
        session = self.store.get_session(session_id)
        if not session:
            return None

        chk = self.store.get_latest_checkpoint(session_id)
        if not chk:
            return session

        # Release any dead lock
        self.store.release_lock(session_id, session.worker_lock_id or "")

        # Restore state tree from checkpoint
        with self.store._get_connection() as conn:
            conn.execute(
                """
                UPDATE sessions
                SET current_step = ?,
                    state_tree = ?,
                    status = ?,
                    worker_lock_id = NULL,
                    lock_expires_at = NULL
                WHERE session_id = ?
                """,
                (chk.step_index, json.dumps(chk.state_payload), SessionStatus.RECOVERED.value, session_id),
            )

        self.store.write_journal(
            JournalEntry(
                entry_id=f"recov_{session_id}_{chk.step_index}",
                session_id=session_id,
                step_id=chk.step_index,
                event_type="RECOVERY_TRIGGERED",
                payload={"recovered_to_step": chk.step_index, "worker_id": self.worker_id},
            )
        )

        logger.info(f"Session {session_id} recovered at step {chk.step_index}")
        return self.store.get_session(session_id)

    def execute_workflow(
        self,
        session_id: str,
        steps: list[tuple[str, Callable[[Dict[str, Any]], Dict[str, Any]]]],
        initial_state: Optional[Dict[str, Any]] = None,
        lease_seconds: float = 20.0,
        kill_signal: Optional[Callable[[int, str], None]] = None,
    ) -> SessionState:
        """Executes workflow steps deterministically with automatic resumption from last checkpoint.

        Args:
            session_id: Session identifier.
            steps: List of (step_name, step_fn).
            initial_state: Optional initial variables.
            lease_seconds: Exclusive lease duration.
            kill_signal: Optional callback (step_num, step_name) invoked right before step completion
                         to simulate sudden kill -9 / container crash.
        """
        session = self.store.get_session(session_id)
        if not session:
            session = self.store.create_session(
                session_id=session_id,
                total_steps=len(steps),
                initial_state=initial_state or {},
            )
        elif session.status in (SessionStatus.FAILED, SessionStatus.RUNNING):
            # Attempt recovery
            session = self.recover_session(session_id) or session

        # Acquire exclusive lease
        if not self.store.acquire_lock(session_id, self.worker_id, lease_seconds=lease_seconds):
            raise RuntimeError(f"Could not acquire lock for session {session_id}: already owned by {session.worker_lock_id}")

        try:
            current_index = session.current_step
            state = dict(session.state_tree)

            for idx in range(current_index, len(steps)):
                step_name, step_fn = steps[idx]
                step_num = idx + 1
                idem_key = f"{session_id}_step_{step_num}_{step_name}"

                # Check if this step was already committed
                if self.store.is_effect_committed(idem_key):
                    logger.info(f"Skipping already committed step {step_num} ({step_name})")
                    # Fetch output payload to advance state tree without re-execution
                    with self.store._get_connection() as conn:
                        row = conn.execute(
                            "SELECT payload FROM committed_effects WHERE idempotency_key = ?",
                            (idem_key,),
                        ).fetchone()
                        if row:
                            state.update(json.loads(row["payload"]))
                    continue

                step_log = StepExecution(
                    step_id=step_num,
                    step_name=step_name,
                    idempotency_key=idem_key,
                    status="running",
                    input_payload=dict(state),
                )
                self.store.log_step(session_id, step_log)

                self.store.write_journal(
                    JournalEntry(
                        entry_id=f"start_{idem_key}",
                        session_id=session_id,
                        step_id=step_num,
                        event_type="STEP_START",
                        idempotency_key=idem_key,
                        payload={"step_name": step_name},
                    )
                )

                try:
                    # Record committed side effect with idempotency key
                    self.store.record_committed_effect(
                        idempotency_key=idem_key,
                        session_id=session_id,
                        step_id=step_num,
                        effect_type="STEP_OUTPUT",
                        payload={"intent": "in_flight"},
                    )

                    # Execute step logic
                    output = step_fn(dict(state))
                    state.update(output)

                    # Simulated sudden crash / kill -9 test hook BEFORE checkpoint
                    if kill_signal:
                        kill_signal(step_num, step_name)

                    # Update committed effect payload
                    with self.store._get_connection() as conn:
                        conn.execute(
                            "UPDATE committed_effects SET payload = ? WHERE idempotency_key = ?",
                            (json.dumps(output), idem_key),
                        )

                    step_log.status = "completed"
                    step_log.output_payload = output
                    step_log.completed_at = self.store.get_session(session_id).updated_at  # type: ignore

                    self.store.log_step(session_id, step_log)
                    self.store.save_checkpoint(
                        session_id,
                        step_num,
                        state,
                        worker_id=self.worker_id,
                        idempotency_key=idem_key,
                    )

                except Exception as ex:
                    # Roll back committed effect intent if execution failed
                    with self.store._get_connection() as conn:
                        conn.execute(
                            "DELETE FROM committed_effects WHERE idempotency_key = ? AND payload LIKE '%in_flight%'",
                            (idem_key,),
                        )

                    step_log.status = "failed"
                    step_log.error_message = str(ex)
                    self.store.log_step(session_id, step_log)

                    self.store.write_journal(
                        JournalEntry(
                            entry_id=f"fail_{idem_key}",
                            session_id=session_id,
                            step_id=step_num,
                            event_type="STEP_FAILED",
                            idempotency_key=idem_key,
                            payload={"error": str(ex)},
                        )
                    )

                    # Mark session as failed
                    with self.store._get_connection() as conn:
                        conn.execute(
                            "UPDATE sessions SET status = ? WHERE session_id = ?",
                            (SessionStatus.FAILED.value, session_id),
                        )
                    raise

            # Mark completed
            with self.store._get_connection() as conn:
                conn.execute(
                    "UPDATE sessions SET status = ? WHERE session_id = ?",
                    (SessionStatus.COMPLETED.value, session_id),
                )

            return self.store.get_session(session_id)  # type: ignore

        finally:
            self.store.release_lock(session_id, self.worker_id)
