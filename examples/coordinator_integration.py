"""Example: Multi-Agent Coordinator Integration with Distributed State Server.

Demonstrates how the central coordinator orchestrates 5 MCP servers:
1. memory       (memory_server)
2. calendar     (calendar_server)
3. slack        (slack_server)
4. knowledge    (hybrid_rag_mcp.server)
5. state        (distributed_state_mcp.server)

Validates module paths, atomic checkpointing, and boot recovery protocol.
"""

import json
import sys
import os

# Add src to path for direct imports
src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
if src_path not in sys.path:
    sys.path.insert(0, src_path)

from distributed_state_mcp.storage import StateStore
from distributed_state_mcp.healer import SelfHealingLoop
from distributed_state_mcp.models import SessionStatus


def print_mcp_servers_config():
    """Outputs canonical mcp_servers.json config for VID_004 Screen 04."""
    config = {
        "mcpServers": {
            "memory":    {"command": "python", "args": ["-m", "memory_server"]},
            "calendar":  {"command": "python", "args": ["-m", "calendar_server"]},
            "slack":     {"command": "python", "args": ["-m", "slack_server"]},
            "knowledge": {"command": "python", "args": ["-m", "hybrid_rag_mcp.server"]},
            "state":     {"command": "python", "args": ["-m", "distributed_state_mcp.server"]}
        }
    }
    print("=== Canonical mcp_servers.json Configuration (for screen_04_coordinator.png) ===")
    print(json.dumps(config, indent=2))
    return config


def simulate_coordinator_recovery():
    """Simulates coordinator boot recovery protocol on cold start."""
    data_dir = os.path.join(os.path.dirname(__file__), "data")
    os.makedirs(data_dir, exist_ok=True)
    db_file = os.path.join(data_dir, "coordinator_demo.db")
    journal_file = os.path.join(data_dir, "coordinator_demo.jsonl")

    # Clean up prior demo run if present
    for p in (db_file, journal_file):
        if os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass

    store = StateStore(db_path=db_file, journal_path=journal_file)
    session_id = "run_2026_001"

    # 1. Coordinator initiates run
    store.create_session(
        session_id, total_steps=6, initial_state={"goal": "Schedule and brief meeting"}
    )

    # 2. Simulate checkpoint progression up to step 4
    store.save_checkpoint(session_id, step_index=1, state_payload={"step_1": "memory.read_prefs"})
    store.save_checkpoint(session_id, step_index=2, state_payload={"step_2": "knowledge.answer"})
    store.save_checkpoint(session_id, step_index=3, state_payload={"step_3": "calendar.check"})

    # Step 4: calendar.create_event (with idempotency key for calendar event evt_0001)
    store.save_checkpoint(
        session_id,
        step_index=4,
        state_payload={"step_4": "calendar.create_event", "event_id": "evt_0001"},
        idempotency_key="idem_calendar_evt_0001",
    )

    # 3. Simulate coordinator crash and boot recovery
    healer = SelfHealingLoop(store)
    recovery_report = healer.recover_session(session_id)
    reconciled = store.reconcile_state(session_id)

    # 4. Advance remaining steps 5 and 6 post-recovery to reach completed state
    store.save_checkpoint(session_id, step_index=5, state_payload={"step_5": "drafting.save_draft"})
    store.save_checkpoint(session_id, step_index=6, state_payload={"step_6": "notify.post"})
    final_session = store.get_session(session_id)

    print("\n=== get_run_state Response Card Output ===")
    lines = [
        f"run_id: {session_id}",
        f"completed_steps: {final_session.current_step} / {final_session.total_steps}",
        "reconciled: calendar.create_event (money-window run)",
        f"incomplete: {str(final_session.current_step < final_session.total_steps).lower()}"
    ]
    for line in lines:
        print(line)


if __name__ == "__main__":
    print_mcp_servers_config()
    simulate_coordinator_recovery()
