# Distributed State Persistence & Self-Healing Agent Loops (MCP Starter)

![Distributed State Persistence Social Preview](social_preview_1280x640.png)

[![Python 3.11+](https://img.shields.io/badge/Python-3.11+-blue.svg?logo=python&logoColor=white)](https://python.org)
[![MCP Standard](https://img.shields.io/badge/MCP-Standardized-00E5FF.svg)](https://modelcontextprotocol.io)
[![SQLite WAL](https://img.shields.io/badge/Storage-SQLite%20WAL-003B57.svg?logo=sqlite&logoColor=white)](https://sqlite.org/wal.html)
[![Kill Matrix 5/5](https://img.shields.io/badge/Kill%20Matrix-5%2F5%20PASS-10B981.svg)](benchmarks/RESULTS.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Production-grade distributed state management and crash-recovery engine for multi-agent loops using Anthropic's **Model Context Protocol (MCP)** and **SQLite in WAL mode**.

When autonomous agents execute complex multi-step workflows across distributed containers or microservices, infrastructure failures are inevitable. Monolithic workflows re-run from scratch—causing duplicate external API charges, corrupted memory trees, and lost compute. **This starter eliminates unrecoverable crashes with zero external database dependencies.**

> [!NOTE]
> **Specification Note:** In earlier architectural blueprints and conceptual design documents, this starter was referenced as `agent-recovery-starter`. The official standardized repository and package name is `NexosAILab/distributed-state-mcp-starter`.

---

## 🎯 Architectural Highlights

1. **Atomic Transactional Storage (SQLite WAL Mode):**  
   Zero external database infrastructure. Uses SQLite with `PRAGMA journal_mode=WAL;` and `PRAGMA synchronous=NORMAL;` ensuring atomic checkpointing without read-write contention.
2. **Deterministic Session Leases:**  
   Optimistic and pessimistic worker leases (`acquire_lock`/`release_lock`) with explicit TTL expirations, preventing multi-worker write collisions.
3. **Event-Driven Audit Journaling:**  
   Append-only `.jsonl` audit log capturing every state transition with strict **timezone-aware ISO 8601 UTC** timestamps.
4. **Strict Idempotency & Side-Effect Deduplication:**  
   Records committed side effects before step completion. Replay and recovery loops skip already executed actions (preventing double Stripe charges or duplicate emails).
5. **Self-Healing Recovery Daemon:**  
   Automatically identifies crashed workers or orphaned locks, replaying the exact state tree from the last verified checkpoint in < 20 ms.

---

## 🏗 System Architecture

```mermaid
flowchart TD
    subgraph Client["Agent Coordinator"]
        LLM["Agent Swarm / Coordinator"]
    end

    subgraph MCP["distributed-state-mcp Server (FastMCP / stdio)"]
        Tools["MCP Tools Interface"]
        Healer["Self-Healing Loop Engine"]
    end

    subgraph Storage["Atomic Persistence Layer"]
        LockMgr["Deterministic Session Leases"]
        IdemMgr["Idempotency Key Verifier"]
        SQLite[("SQLite WAL Database")]
        Journal[("JSONL Audit Trail")]
    end

    LLM <-->|"tools/call"| Tools
    Tools -->|"acquire_lock"| LockMgr
    Tools -->|"check_committed"| IdemMgr
    Tools -->|"save_checkpoint"| SQLite
    Tools -->|"append_event"| Journal
    Healer -.->|"recover_stale_session"| LockMgr
    Healer -.->|"reconcile_state"| SQLite
```

---

## 📊 Empirical Kill Matrix Benchmark (RESULTS.md)

We subjected the engine to a simulated sudden `SIGKILL` (`kill -9`) stress matrix across **5 critical pipeline cut points (K1..K5)** comparing **Naive Restart** (re-executing from step 0) vs **Self-Healing (WAL)**:

| Cut Point (Crash Trigger) | Execution Mode | Re-executed Steps | Duplicated Side Effects | Lost Steps | Resume Latency | Final Session State |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **K1 (Step 1 Ingestion)** | Naive Restart | 1 | 0 | 0 | 0.01 ms | ❌ `COMPLETED (Duplicated)` |
| **K1 (Step 1 Ingestion)** | **Self-Healing (WAL)** | **0** | **0** | **0** | **19.21 ms** | ✅ `COMPLETED (Deterministic)` |
| **K2 (Step 2 Validation)** | Naive Restart | 2 | 0 | 0 | 0.00 ms | ❌ `COMPLETED (Duplicated)` |
| **K2 (Step 2 Validation)** | **Self-Healing (WAL)** | **0** | **0** | **0** | **12.62 ms** | ✅ `COMPLETED (Deterministic)` |
| **K3 (Step 3 Payment API)** | Naive Restart | 3 | 1 | 0 | 0.00 ms | ❌ `COMPLETED (Duplicated)` |
| **K3 (Step 3 Payment API)** | **Self-Healing (WAL)** | **0** | **0** | **0** | **19.46 ms** | ✅ `COMPLETED (Deterministic)` |
| **K4 (Step 4 Database Sync)** | Naive Restart | 4 | 1 | 0 | 0.00 ms | ❌ `COMPLETED (Duplicated)` |
| **K4 (Step 4 Database Sync)** | **Self-Healing (WAL)** | **0** | **0** | **0** | **5.60 ms** | ✅ `COMPLETED (Deterministic)` |
| **K5 (Step 5 Notification)** | Naive Restart | 5 | 2 | 0 | 0.00 ms | ❌ `COMPLETED (Duplicated)` |
| **K5 (Step 5 Notification)** | **Self-Healing (WAL)** | **0** | **0** | **0** | **2.47 ms** | ✅ `COMPLETED (Deterministic)` |

### Summary Metrics:
- **Total Re-executed Steps Eliminated:** **15 steps saved (100% compute preservation)**
- **Side-Effect Duplication:** **0 duplicate API calls (Zero idempotency violations)**
- **Average Resume Latency:** **11.87 ms**
- **Data Integrity Score:** **5/5 PASS (100% deterministic recovery)**

*Full reproducible test harness available in [`benchmarks/run_kill_matrix.py`](benchmarks/run_kill_matrix.py).*

---

## 🚀 Quickstart

### 1. Installation

Requiere Python 3.11 o superior. Probado en Python 3.14.10 (suite de 9 tests y benchmark Kill Matrix 5/5); las versiones 3.11 a 3.13 no se han probado.

```bash
git clone https://github.com/NexosAILab/distributed-state-mcp-starter.git
cd distributed-state-mcp-starter
pip install -e .[dev]
```

### 2. Run Test Suite

```bash
pytest -v
```

### 3. Run Benchmark Matrix

```bash
python benchmarks/run_kill_matrix.py
```

### 4. Configure in Agent Coordinator (`mcp_servers.json`)

```json
{
  "mcpServers": {
    "distributed-state": {
      "command": "distributed-state-mcp",
      "env": {
        "DISTRIBUTED_STATE_DB": "distributed_state.db",
        "DISTRIBUTED_STATE_JOURNAL": "audit_journal.jsonl"
      }
    }
  }
}
```

---

## 🛠 Available MCP Tools

| Tool | Parameters | Description |
| :--- | :--- | :--- |
| `create_agent_session` | `session_id`, `total_steps`, `initial_state_json` | Initializes a managed session with baseline checkpoint 0 |
| `save_agent_checkpoint` | `session_id`, `step_index`, `state_json`, `worker_id`, `idempotency_key` | Atomically commits step checkpoint and state payload in SQLite WAL |
| `get_session_state` | `session_id` | Fetches complete state tree, lock lease status, and step logs |
| `reconcile_agent_state` | `session_id` | Audits and validates committed checkpoints and side effects |
| `recover_stale_session` | `session_id` | Heals crashed or orphaned session and restores execution tree |
| `purge_expired_sessions` | `max_age_hours` | Cleans up completed sessions past retention window |

---

## 🌐 Nexos AI Lab Ecosystem

- **YouTube Master Video:** [Nexos AI Lab Channel](https://www.youtube.com/@NexosAILab)
- **Web Hub:** [nexosailab.vercel.app](https://nexosailab.vercel.app)
- **Organization:** [github.com/NexosAILab](https://github.com/NexosAILab)
- **License:** Open source under the [MIT License](LICENSE).
