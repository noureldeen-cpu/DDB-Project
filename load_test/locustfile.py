"""Locust load-testing suite for the Distributed Banking Transfer System.

Simulates:
1. High-concurrency account insertions (POST /accounts).
2. High-concurrency transfers (POST /transfers) across shared hot accounts to
   deliberately trigger CockroachDB SQLSTATE 40001 serialization retries.
3. Periodic idempotency replay verification using previously committed keys.
"""

from __future__ import annotations

import logging
import random
import threading
import uuid

import requests
from locust import HttpUser, between, events, task

logger = logging.getLogger("locust.banking")

# Shared hot accounts deliberately contended by all Locust virtual users
HOT_ACCOUNT_IDS: list[str] = []
RECENT_IDEMPOTENCY_KEYS: list[tuple[str, str, str, str]] = []
STATE_LOCK = threading.Lock()
NUM_HOT_ACCOUNTS = 4
INITIAL_HOT_BALANCE = "1000000.00"


@events.test_start.add_listener
def seed_hot_accounts(environment, **kwargs) -> None:
    """Create a small pool of high-balance hot accounts before load begins."""
    base_url = (environment.host or "http://127.0.0.1:8000").rstrip("/")
    HOT_ACCOUNT_IDS.clear()
    RECENT_IDEMPOTENCY_KEYS.clear()

    logger.info("Seeding %d shared hot accounts at %s...", NUM_HOT_ACCOUNTS, base_url)
    for idx in range(NUM_HOT_ACCOUNTS):
        resp = requests.post(
            f"{base_url}/accounts",
            json={
                "owner_name": f"HotAccount-{idx + 1}",
                "balance": INITIAL_HOT_BALANCE,
            },
            timeout=10,
        )
        resp.raise_for_status()
        account_id = resp.json()["id"]
        HOT_ACCOUNT_IDS.append(account_id)

    logger.info("Seeded hot accounts: %s", HOT_ACCOUNT_IDS)


class BankingUser(HttpUser):
    """Simulated banking API client generating concurrent inserts and hot transfers."""

    wait_time = between(0.05, 0.25)

    @task(3)
    def create_account(self) -> None:
        """Concurrent account insertion using UUID primary keys."""
        owner = f"LoadUser-{uuid.uuid4().hex[:8]}"
        initial_balance = f"{random.randint(100, 10000)}.00"
        with self.client.post(
            "/accounts",
            json={"owner_name": owner, "balance": initial_balance},
            name="POST /accounts",
            catch_response=True,
        ) as resp:
            if resp.status_code == 201:
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")

    @task(10)
    def hot_account_transfer(self) -> None:
        """High-contention transfer between shared hot accounts to trigger 40001 retries."""
        if len(HOT_ACCOUNT_IDS) < 2:
            return

        from_id, to_id = random.sample(HOT_ACCOUNT_IDS, 2)
        idem_key = f"locust-{uuid.uuid4()}"
        amount = f"{random.randint(1, 25)}.00"

        with self.client.post(
            "/transfers",
            json={
                "idempotency_key": idem_key,
                "from_account_id": from_id,
                "to_account_id": to_id,
                "amount": amount,
            },
            name="POST /transfers (hot)",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                data = resp.json()
                if data.get("status") == "COMPLETED":
                    with STATE_LOCK:
                        if len(RECENT_IDEMPOTENCY_KEYS) < 200:
                            RECENT_IDEMPOTENCY_KEYS.append((idem_key, from_id, to_id, amount))
                    resp.success()
                else:
                    resp.failure(f"Unexpected transfer status: {data}")
            else:
                resp.failure(f"Transfer failed ({resp.status_code}): {resp.text}")

    @task(2)
    def replay_idempotent_transfer(self) -> None:
        """Replay a previously committed idempotency key and verify no double-debit."""
        with STATE_LOCK:
            if not RECENT_IDEMPOTENCY_KEYS:
                return
            idem_key, from_id, to_id, amount = random.choice(RECENT_IDEMPOTENCY_KEYS)

        with self.client.post(
            "/transfers",
            json={
                "idempotency_key": idem_key,
                "from_account_id": from_id,
                "to_account_id": to_id,
                "amount": amount,
            },
            name="POST /transfers (idempotent replay)",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200 and resp.json().get("idempotent_replay") is True:
                resp.success()
            else:
                resp.failure(f"Expected idempotent_replay=True, got {resp.status_code}: {resp.text}")

    @task(1)
    def check_node_stats(self) -> None:
        """Observe CockroachDB node load distribution and retry metrics."""
        self.client.get("/stats/nodes", name="GET /stats/nodes")
