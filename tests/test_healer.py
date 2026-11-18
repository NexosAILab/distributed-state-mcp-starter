"""Tests for SelfHealingLoop: crash simulation and deterministic resumption."""

import pytest
from distributed_state_mcp.storage import StateStore
from distributed_state_mcp.healer import SelfHealingLoop
from distributed_state_mcp.models import SessionStatus


def test_self_healing_resumption_after_crash(tmp_path):
    db_file = tmp_path / "healer.db"
    store = StateStore(db_file)
    healer_1 = SelfHealingLoop(store, worker_id="worker_crasher")

    session_id = "job_financial_report"

    # Step definitions
    def step_extract(state):
        return {"data_extracted": 1500}

    def step_transform(state):
        return {"data_transformed": True}

    def step_crash(state):
        raise ConnectionResetError("Simulated container crash or network drop during calculation")

    def step_load(state):
        return {"report_loaded": "s3://reports/2026.pdf"}

    flawed_pipeline = [
        ("extract", step_extract),
        ("transform", step_transform),
        ("crunch", step_crash),
        ("load", step_load),
    ]

    # Run 1: Must fail at step 3 ("crunch")
    with pytest.raises(ConnectionResetError):
        healer_1.execute_workflow(session_id, flawed_pipeline)

    # Inspect state: Should be checkpointed at step 2, marked FAILED
    crashed_session = store.get_session(session_id)
    assert crashed_session.status == SessionStatus.FAILED
    assert crashed_session.current_step == 2
    assert crashed_session.state_tree["data_extracted"] == 1500
    assert crashed_session.state_tree["data_transformed"] is True

    # Fix the step for Run 2 (worker reboot / healed microservice)
    def step_crunch_fixed(state):
        return {"kpis": {"mrr": 50000}}

    healed_pipeline = [
        ("extract", step_extract),
        ("transform", step_transform),
        ("crunch", step_crunch_fixed),
        ("load", step_load),
    ]

    healer_2 = SelfHealingLoop(store, worker_id="worker_healer")
    final_session = healer_2.execute_workflow(session_id, healed_pipeline)

    # Verification: Steps 1 & 2 were NOT re-executed, pipeline resumed exactly at step 3
    assert final_session.status == SessionStatus.COMPLETED
    assert final_session.current_step == 4
    assert final_session.state_tree["kpis"]["mrr"] == 50000
    assert final_session.state_tree["report_loaded"] == "s3://reports/2026.pdf"


def test_stale_session_recovery_tool(tmp_path):
    db_file = tmp_path / "healer_tool.db"
    store = StateStore(db_file)

    session = store.create_session("stale_job", total_steps=4, initial_state={"count": 0})
    store.save_checkpoint("stale_job", 1, {"count": 10}, worker_id="dead_worker")
    store.save_checkpoint("stale_job", 2, {"count": 20}, worker_id="dead_worker")

    # Simulate abandoned running lock
    store.acquire_lock("stale_job", worker_id="dead_worker", lease_seconds=0.1)

    healer = SelfHealingLoop(store, worker_id="recovery_daemon")
    recovered = healer.recover_session("stale_job")

    assert recovered.status == SessionStatus.RECOVERED
    assert recovered.current_step == 2
    assert recovered.state_tree["count"] == 20
    assert recovered.worker_lock_id is None
