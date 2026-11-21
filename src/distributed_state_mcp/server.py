"""Model Context Protocol (MCP) server exposing atomic state persistence, journaling and self-healing tools."""

from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict, Optional
from mcp.server.fastmcp import FastMCP

from distributed_state_mcp.healer import SelfHealingLoop
from distributed_state_mcp.models import SessionStatus
from distributed_state_mcp.storage import StateStore

DB_PATH = os.environ.get("DISTRIBUTED_STATE_DB", "distributed_state.db")
JOURNAL_PATH = os.environ.get("DISTRIBUTED_STATE_JOURNAL", "distributed_state.jsonl")
store = StateStore(DB_PATH, journal_path=JOURNAL_PATH)
mcp = FastMCP("distributed-state-mcp")


@mcp.tool()
def create_agent_session(session_id: str, total_steps: int = 5, initial_state_json: str = "{}") -> str:
    """Create a new managed agent session with baseline state checkpoint.

    Args:
        session_id: Unique session identifier.
        total_steps: Number of expected steps in workflow.
        initial_state_json: JSON string of initial variables/parameters.
    """
    try:
        init_state = json.loads(initial_state_json)
    except Exception:
        init_state = {}

    session = store.create_session(session_id, total_steps, init_state)
    return json.dumps({
        "status": "success",
        "session_id": session.session_id,
        "current_step": session.current_step,
        "state_tree": session.state_tree,
    }, indent=2)


@mcp.tool()
def save_agent_checkpoint(
    session_id: str,
    step_index: int,
    state_json: str,
    worker_id: str = "mcp_worker",
    idempotency_key: str = "",
) -> str:
    """Save an atomic checkpoint for an agent step in SQLite WAL with idempotency key.

    Args:
        session_id: The session being executed.
        step_index: Integer index of completed step.
        state_json: JSON string containing the new accumulated state tree.
        worker_id: Worker identifier performing write.
        idempotency_key: Optional unique deduplication key.
    """
    try:
        state = json.loads(state_json)
    except Exception as e:
        return json.dumps({"status": "error", "message": f"Invalid JSON: {e}"})

    chk = store.save_checkpoint(
        session_id,
        step_index,
        state,
        worker_id=worker_id,
        idempotency_key=idempotency_key or None,
    )
    return json.dumps({
        "status": "success",
        "checkpoint_id": chk.checkpoint_id,
        "step_index": chk.step_index,
        "idempotency_key": chk.idempotency_key,
        "created_at": chk.created_at,
    }, indent=2)


@mcp.tool()
def get_session_state(session_id: str) -> str:
    """Fetch complete session state, current step, locks, and execution history.

    Args:
        session_id: Unique session identifier.
    """
    session = store.get_session(session_id)
    if not session:
        return json.dumps({"status": "error", "message": f"Session '{session_id}' not found."})

    return session.model_dump_json(indent=2)


@mcp.tool()
def reconcile_agent_state(session_id: str) -> str:
    """Audit and reconcile state tree by verifying valid checkpoints and committed side effects.

    Args:
        session_id: Session identifier to reconcile.
    """
    reconciliation = store.reconcile_state(session_id)
    return json.dumps(reconciliation, indent=2)


@mcp.tool()
def recover_stale_session(session_id: str) -> str:
    """Auto-heal and recover an interrupted, crashed or stale session to its last valid checkpoint.

    Args:
        session_id: Session identifier to recover.
    """
    healer = SelfHealingLoop(store)
    session = healer.recover_session(session_id)
    if not session:
        return json.dumps({"status": "error", "message": f"Session '{session_id}' could not be recovered."})

    return json.dumps({
        "status": "recovered",
        "session_id": session.session_id,
        "recovered_step": session.current_step,
        "state_tree": session.state_tree,
        "session_status": session.status.value,
    }, indent=2)


@mcp.tool()
def purge_expired_sessions(max_age_hours: float = 24.0) -> str:
    """Purge completed or failed sessions older than a retention threshold.

    Args:
        max_age_hours: Retention window in hours.
    """
    purged = store.purge_expired_sessions(max_age_seconds=max_age_hours * 3600.0)
    return json.dumps({"status": "success", "purged_count": purged})


def main():
    mcp.run()


if __name__ == "__main__":
    main()
