# Stress & Failover Testing Documentation

This document describes the two stress-testing suites included in `load_test/` and how to run and verify them against the **Simple Banking Transfer System**.

---

## Prerequisites

1. Ensure the 3-node CockroachDB cluster and HAProxy are running:
   ```powershell
   docker compose up -d
   docker compose ps
   ```
2. Ensure the FastAPI backend is running in a terminal with `.venv` activated:
   ```powershell
   uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
   ```
   Keep this terminal visible to observe real-time `SQLSTATE 40001` retry logs and connection failover events.

---

## Stress Test 1: High-Concurrency Insertions, `40001` Contention & Idempotency

**Script:** [`load_test/locustfile.py`](../load_test/locustfile.py)

### Purpose
Validates that the system handles high-concurrency writes and hot-row contention without data corruption or dropped requests:
- **Concurrent Account Insertions (`POST /accounts`)**: Verifies that `UUID` (`gen_random_uuid()`) primary keys distribute inserts evenly across CockroachDB Raft ranges without sequential hotspots.
- **Hot-Account Transfers (`POST /transfers`)**: Virtual users contend on a small pool of 4 shared hot accounts (`HotAccount-1` through `HotAccount-4`), deliberately triggering CockroachDB `SerializationFailure` (`SQLSTATE 40001`) conflicts.
- **Idempotency Replay (`POST /transfers`)**: Re-sends previously committed `idempotency_key` values and asserts that `idempotent_replay` is `true` without double-debiting.
- **Node Distribution (`GET /stats/nodes`)**: Periodically queries transaction counts grouped by serving `node_id`.

### How to Run

**Headless 30-second burst (PowerShell / Bash):**
```powershell
locust -f load_test/locustfile.py --host http://127.0.0.1:8000 --headless -u 50 -r 10 -t 30s
```

**Web UI mode:**
```powershell
locust -f load_test/locustfile.py --host http://127.0.0.1:8000
```
Open `http://localhost:8089`, set **50 users** and **spawn rate 10**, and start the test.

### Expected Results & Verification
- **Locust summary**: `0%` failures across all endpoints.
- **FastAPI console**: Displays `SerializationFailure (SQLSTATE 40001)` warnings followed by exponential-backoff retries that succeed.
- **Cluster distribution**: Calling `GET http://127.0.0.1:8000/stats/nodes` shows transactions distributed across `node_id` `1`, `2`, and `3`, with `retry_metrics.serialization_retries > 0`.

---

## Stress Test 2: Live Node Failure (`docker stop crdb2`) Without Downtime

**Script:** [`load_test/stress_failover.py`](../load_test/stress_failover.py)

### Purpose
Demonstrates **zero-downtime high availability** and **ACID balance conservation** when a CockroachDB node crashes mid-traffic:
- Seeds a set of hot accounts with a known total balance (`4 * 100,000.00 = 400,000.00`).
- Spawns concurrent worker threads continuously performing account insertions (`25%`), hot-account transfers (`65%`), and idempotency replay checks (`10%`).
- Survives a live `docker stop crdb2` via HAProxy health checks (`/health?ready=1`) and `psycopg_pool` connection failover (`OperationalError` / `InterfaceError` recovery).
- Verifies at the end of the run that the sum of all hot-account balances equals the exact initial total (`Balance conserved: True`).

### How to Run

1. **Terminal 1** — Start the stress & failover script:
   ```powershell
   python load_test/stress_failover.py --url http://127.0.0.1:8000 --threads 10 --duration 60
   ```
2. **Terminal 2** — After ~15 seconds of traffic, stop `crdb2` live:
   ```powershell
   docker stop crdb2
   ```
3. **Terminal 2** — After the test completes (or to restore the cluster), bring `crdb2` back online:
   ```powershell
   docker start crdb2
   ```

### Expected Results & Verification
- **HAProxy Stats (`http://localhost:8404`)**: `crdb2` transitions to `DOWN`, while `crdb1` and `crdb3` remain `UP` and serve all traffic.
- **FastAPI console**: Logs `Connection failover triggered ... Acquiring fresh connection from pool` and continues processing requests.
- **Stress script output**: `errors=0` throughout the node outage, traffic shifts to the surviving nodes (`nodes={1: ..., 3: ...}`), and the final summary reports:
  ```text
  Errors             : 0
  Balance conserved  : True (expected=400000.00, actual=400000.00)
  ```

---

## Observed Execution Results (2026-12-14)

Both stress tests were executed live against the 3-node CockroachDB v23.1.0 cluster behind HAProxy 3.0 and FastAPI (`http://127.0.0.1:8000`).

### Stress Test 1 Results (Locust: 50 Users, Spawn Rate 10, 30s)

Command executed:
```powershell
locust -f load_test/locustfile.py --host http://127.0.0.1:8000 --headless -u 50 -r 10 -t 30s
```

| Endpoint | Requests | Failures | Avg (ms) | Median (ms) | 95%ile (ms) | Max (ms) | Req/s |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `GET /stats/nodes` | 122 | 0 (0.00%) | 221 | 230 | 390 | 527 | 4.21 |
| `POST /accounts` | 374 | 0 (0.00%) | 202 | 210 | 380 | 733 | 12.90 |
| `POST /transfers (hot)` | 1,160 | 0 (0.00%) | 695 | 310 | 2,400 | 18,448 | 40.01 |
| `POST /transfers (idempotent replay)` | 238 | 0 (0.00%) | 202 | 210 | 380 | 675 | 8.21 |
| **Aggregated** | **1,894** | **0 (0.00%)** | **505** | **260** | **1,900** | **18,448** | **65.33** |

- **Cluster Transaction Delta (`GET /stats/nodes`)**:
  - Total cluster transactions rose from `6,652` to `7,835` (`+1,183` distributed across Node 1: `+571`, Node 2: `+278`, Node 3: `+334`).
  - `SQLSTATE 40001` serialization retries rose from `1,341` to `2,211` (**`+870` retries resolved automatically with 0 failed requests**).
  - All `238` idempotency replay checks returned `idempotent_replay: true` without double-debiting.

---

### Stress Test 2 Results (Live Failover: 10 Threads, 40s, `docker stop crdb2` at ~12s)

Command executed:
```powershell
python load_test/stress_failover.py --url http://127.0.0.1:8000 --threads 10 --duration 40
```

During active concurrent load, `docker stop crdb2` was executed in a separate terminal (container `crdb2` held CockroachDB `node_id = 3`).

- **Live Telemetry Snippets**:
  ```text
  [t= 12.3s] inserts=238 | transfers=561 | replays=86  | errors=0 | nodes={1: 257, 2: 159, 3: 145} | 40001_retries=2363 | failovers=20 | probe_node=3
  [t= 22.5s] inserts=433 | transfers=1052| replays=172 | errors=0 | nodes={1: 478, 2: 287, 3: 287} | 40001_retries=2494 | failovers=20 | probe_node=1
  [t= 24.6s] inserts=478 | transfers=1141| replays=185 | errors=0 | nodes={1: 519, 2: 322, 3: 300} | 40001_retries=2513 | failovers=25 | probe_node=2
  [t= 38.9s] inserts=744 | transfers=1776| replays=273 | errors=0 | nodes={1: 920, 2: 556, 3: 300} | 40001_retries=2696 | failovers=25 | probe_node=1
  ```
  Notice `node_id = 3` (`crdb2`) stopped receiving requests at `300` hits while `failovers` incremented from `20` to `25` (`+5` recovered connection failovers) and surviving nodes `1` and `2` absorbed all remaining traffic with **zero HTTP errors**.

- **Final Summary Output**:
  ```text
  Accounts created   : 781
  Transfers completed: 1870
  Idempotent replays : 289
  Errors             : 0
  Serving node hits  : {1: 974, 2: 596, 3: 300}
  Balance conserved  : True (expected=400000.00, actual=400000.00)
  ```
  - `SQLSTATE 40001` serialization retries during Stress Test 2: `+518` (`2,211` → `2,729`), all recovered transparently.
  - Connection failovers recovered cleanly: `+5` (`20` → `25`), with **0 failed requests** and exact ACID balance conservation (`400000.00` expected = `400000.00` actual).
  - Container `crdb2` was restarted afterward (`docker start crdb2`), returning the cluster to 3 healthy nodes.

