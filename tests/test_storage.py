"""Unit and integration tests for StateStore and SQLite WAL concurrency."""

import concurrent.futures
import time
from distributed_state_mcp.storage import StateStore
from distributed_state_mcp.models import SessionStatus


def test_session_lifecycle(tmp_path):
    db_file = tmp_path / "test_state.db"
    store = StateStore(db_file)

    session = store.create_session("sess_001", total_steps=3, initial_state={"task": "ETL"})
    assert session.session_id == "sess_001"
    assert session.current_step == 0
    assert session.state_tree["task"] == "ETL"
    assert session.status == SessionStatus.IDLE

    # Advance checkpoint 1
    chk1 = store.save_checkpoint("sess_001", 1, {"task": "ETL", "step1": "done"}, worker_id="w1")
    assert chk1.step_index == 1
    assert chk1.state_payload["step1"] == "done"

    updated = store.get_session("sess_001")
    assert updated.current_step == 1
    assert updated.state_tree["step1"] == "done"


def test_deterministic_worker_locking(tmp_path):
    db_file = tmp_path / "test_lock.db"
    store = StateStore(db_file)
    store.create_session("sess_lock", total_steps=2)

    # Worker 1 acquires lease
    assert store.acquire_lock("sess_lock", worker_id="worker_A", lease_seconds=1.0) is True

    # Worker 2 attempts collision while lease active -> MUST fail
    assert store.acquire_lock("sess_lock", worker_id="worker_B", lease_seconds=1.0) is False

    # Wait for lease to expire
    time.sleep(1.1)

    # Worker 2 can now seize the expired lease
    assert store.acquire_lock("sess_lock", worker_id="worker_B", lease_seconds=1.0) is True
    store.release_lock("sess_lock", worker_id="worker_B")


def test_concurrent_worker_writes_no_corruption(tmp_path):
    """Stress test: 10 concurrent threads hammering checkpoints on separate sessions."""
    db_file = tmp_path / "test_concurrency.db"
    store = StateStore(db_file)

    num_sessions = 10
    for i in range(num_sessions):
        store.create_session(f"conc_sess_{i}", total_steps=5)

    def write_worker(sess_idx):
        sid = f"conc_sess_{sess_idx}"
        for step in range(1, 6):
            store.save_checkpoint(sid, step, {"step": step, "worker": f"thread_{sess_idx}"})
        return sid

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(write_worker, i) for i in range(num_sessions)]
        results = [f.result() for f in concurrent.futures.as_completed(futures)]

    assert len(results) == num_sessions
    for i in range(num_sessions):
        s = store.get_session(f"conc_sess_{i}")
        assert s.current_step == 5
        assert s.state_tree["step"] == 5
