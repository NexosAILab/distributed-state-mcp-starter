"""Self-healing loop engine: detects interrupted executions, restores state, and resumes workflows."""

from __future__ import annotations

import json
import logging
from typing import Any, Callable, Dict, Optional

from distributed_state_mcp.models import SessionState, SessionStatus, StepExecution
from distributed_state_mcp.storage import StateStore

logger = logging.getLogger("distributed_state_mcp.healer")


class SelfHealingLoop:
    """Supervises multi-step agent workflows with automatic crash recovery."""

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

        logger.info(f"Session {session_id} recovered at step {chk.step_index}")
        return self.store.get_session(session_id)

    def execute_workflow(
        self,
        session_id: str,
        steps: list[tuple[str, Callable[[Dict[str, Any]], Dict[str, Any]]]],
        initial_state: Optional[Dict[str, Any]] = None,
        lease_seconds: float = 20.0,
    ) -> SessionState:
        """Executes workflow steps deterministically with automatic resumption from last checkpoint."""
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

                step_log = StepExecution(
                    step_id=step_num,
                    step_name=step_name,
                    status="running",
                    input_payload=dict(state),
                )

                try:
                    # Execute step
                    output = step_fn(dict(state))
                    state.update(output)

                    step_log.status = "completed"
                    step_log.output_payload = output
                    step_log.completed_at = self.store.get_session(session_id).updated_at  # type: ignore

                    self.store.log_step(session_id, step_log)
                    self.store.save_checkpoint(session_id, step_num, state, worker_id=self.worker_id)

                except Exception as ex:
                    step_log.status = "failed"
                    step_log.error_message = str(ex)
                    self.store.log_step(session_id, step_log)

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
