# Distributed Banking Transfer System

A production-structured Distributed Database Systems project built with **CockroachDB v23.1**, **HAProxy**, **FastAPI** (Swagger UI), **psycopg (v3)**, and **Locust**. It demonstrates serializable distributed transactions, automatic SQLSTATE `40001` retry handling, idempotent money transfers, round-robin SQL load balancing, and live node-failure survival.

---

## Architecture Overview

```text
                     +------------------------+
                     |   Clients / Locust /   |
                     |   Swagger UI (/docs)   |
                     +-----------+------------+
                                 | HTTP (port 8000)
                                 v
                     +-----------+------------+
                     |     FastAPI Backend    |
                     |  psycopg3 + Connection |
                     |   Pool + 40001 Retry   |
                     +-----------+------------+
                                 | PostgreSQL wire (port 26257)
                                 v
                     +-----------+------------+
                     |    HAProxy (3.0)       |
                     |  TCP Round-Robin +     |
                     |  /health?ready=1 check |
                     |  Stats UI: :8404       |
                     +--+---------+--------+--+
                        |         |        |
          +-------------+         |        +-------------+
          v                       v                      v
   +------+------+         +------+------+        +------+------+
   |    crdb1    | <-----> |    crdb2    | <----> |    crdb3    |
   |  Raft Node  |  Raft   |  Raft Node  |  Raft  |  Raft Node  |
   |  UI: :8090  |         |  UI: :8081  |        |  UI: :8082  |
   +-------------+         +-------------+        +-------------+
```

### Key Distributed Systems Guarantees

- **3-Node Raft Consensus**: Every table range is replicated across `crdb1`, `crdb2`, and `crdb3` (default replication factor 3), tolerating 1 node failure (`quorum = 2/3`) with zero data loss.
- **UUID Primary Keys (`gen_random_uuid()`)**: Avoids sequential integer range hotspots by scattering inserts evenly across Raft ranges.
- **HAProxy Health-Checked Load Balancing**: Balances SQL connections across healthy CockroachDB nodes using `GET /health?ready=1` on port `8080` (`roundrobin`).
- **CockroachDB `40001` Serialization Retries**: `app/db.py` implements `run_transaction(conn, op)` with exponential backoff and jitter on `psycopg.errors.SerializationFailure`.
- **Connection Failover**: Handles `OperationalError` and `InterfaceError` by discarding broken sockets and acquiring fresh pooled connections routed to surviving nodes.
- **Idempotent Transfers**: Enforces `idempotency_key` (`UNIQUE NOT NULL`) and handles `UniqueViolation` safely so retries never double-debit or double-credit.

---

## Entity-Relationship Diagram (ERD)

```mermaid
erDiagram
    ACCOUNTS {
        UUID id PK "gen_random_uuid()"
        STRING owner_name "NOT NULL"
        DECIMAL balance "DECIMAL(18,2) NOT NULL CHECK (balance >= 0)"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
    }

    TRANSACTIONS {
        UUID id PK "gen_random_uuid()"
        STRING idempotency_key UK "UNIQUE NOT NULL"
        UUID from_account_id FK "NOT NULL -> accounts.id"
        UUID to_account_id FK "NOT NULL -> accounts.id"
        DECIMAL amount "DECIMAL(18,2) NOT NULL CHECK (amount > 0)"
        STRING status "NOT NULL"
        INT node_id "Serving CockroachDB node"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
    }

    ACCOUNTS ||--o{ TRANSACTIONS : "sends (from_account_id)"
    ACCOUNTS ||--o{ TRANSACTIONS : "receives (to_account_id)"
```

---

## Project Structure

```text
.
├── app/
│   ├── __init__.py
│   ├── config.py          # Environment configuration
│   ├── db.py              # psycopg3 pool, 40001 retry loop, failover handling
│   ├── main.py            # FastAPI endpoints and Swagger UI setup
│   ├── schemas.py         # Pydantic request/response models
│   └── services.py        # Transactional business logic & idempotency
├── db/
│   └── schema.sql         # Distributed CockroachDB schema & secondary indexes
├── docs/
│   └── erd.mmd            # Mermaid ERD diagram source
├── haproxy/
│   └── haproxy.cfg        # TCP round-robin + HTTP readiness health checks
├── load_test/
│   ├── locustfile.py      # Locust concurrency, contention & idempotency suite
│   └── stress_failover.py # Multi-threaded live failover & conservation verifier
├── docker-compose.yml     # 3-node CRDB cluster + crdb-init + HAProxy
├── requirements.txt
└── README.md
```

---

## Setup & Execution Guide

### 1. Start the CockroachDB Cluster & HAProxy

The `crdb-init` container automatically runs `cockroach init` and applies `db/schema.sql` once the nodes are listening.

**PowerShell (Windows):**

```powershell
docker compose up -d
docker compose ps
```

**Bash (Linux/macOS):**

```bash
docker compose up -d
docker compose ps
```

Verify the dashboards in your browser:

- **CockroachDB Admin UI**: `http://localhost:8090` (mapped from container port `8080`)
- **HAProxy Stats Dashboard**: `http://localhost:8404`

---

### 2. Install Python Dependencies & Launch FastAPI

**PowerShell (Windows):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

**Bash (Linux/macOS):**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

Optional environment variable override (defaults to HAProxy on `localhost:26257`):

- PowerShell: `$env:DATABASE_URL="postgresql://root@localhost:26257/bank?sslmode=disable"`
- Bash: `export DATABASE_URL="postgresql://root@localhost:26257/bank?sslmode=disable"`

Open **Swagger UI** at:

- `http://localhost:8000/docs`

---

### 3. Stress Test Case 1: High-Concurrency Insertions, Hot Contention & Idempotency (Locust)

In a new terminal (with the virtual environment activated):

**PowerShell / Bash (Web UI mode):**

```bash
locust -f load_test/locustfile.py --host http://127.0.0.1:8000
```

Open `http://localhost:8089` and start a swarm (e.g., **50 users**, **spawn rate 10**).

**PowerShell / Bash (Headless 30-second burst):**

```bash
locust -f load_test/locustfile.py --host http://127.0.0.1:8000 --headless -u 50 -r 10 -t 30s
```

Watch the FastAPI terminal logs to observe `SerializationFailure (SQLSTATE 40001)` retries being caught and resolved transparently, then inspect node distribution via:

- `GET http://127.0.0.1:8000/stats/nodes`

---

### 4. Stress Test Case 2: Live Node Failure (`docker stop crdb2`) Without Downtime

In terminal 1, start the standalone multi-threaded stress and failover script:

**PowerShell / Bash:**

```bash
python load_test/stress_failover.py --url http://127.0.0.1:8000 --threads 10 --duration 60
```

While the script is actively inserting accounts and transferring funds across shared hot accounts, run the following in terminal 2:

**PowerShell / Bash:**

```bash
docker stop crdb2
```

Observe:

1. `stress_failover.py` continues completing requests with **0 errors** while traffic shifts to the surviving nodes (`crdb1` and `crdb3`).
2. FastAPI logs show connection failover events acquiring fresh pooled connections from HAProxy.
3. HAProxy stats (`http://localhost:8404`) mark `crdb2` as `DOWN`.
4. At completion, `stress_failover.py` verifies `Balance conserved: True`.

To restore the stopped node back into the cluster:

**PowerShell / Bash:**

```bash
docker start crdb2
```

---

### 5. Teardown

**PowerShell / Bash:**

```bash
docker compose down -v
```
