"""Standalone multi-threaded stress and live-failover verification script.

Continuously sends concurrent account insertions and hot-account transfers while
logging serving CockroachDB node IDs, SQLSTATE 40001 serialization retries,
HAProxy failover events, and balance conservation invariants.

Run this script and execute `docker stop crdb2` in another terminal to observe
zero-downtime failover across the remaining CockroachDB nodes.
"""

from __future__ import annotations

import argparse
import random
import signal
import sys
import threading
import time
import uuid
from collections import Counter
from decimal import Decimal

import requests


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stress test and live failover monitor for the Distributed Banking API."
    )
    parser.add_argument(
        "--url",
        default="http://127.0.0.1:8000",
        help="Base URL of the FastAPI service (default: http://127.0.0.1:8000).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=8,
        help="Number of concurrent worker threads (default: 8).",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=60,
        help="Test duration in seconds; 0 runs until Ctrl+C (default: 60).",
    )
    parser.add_argument(
        "--hot-accounts",
        type=int,
        default=4,
        help="Number of shared hot accounts to contend on (default: 4).",
    )
    return parser.parse_args()


def seed_accounts(base_url: str, count: int) -> tuple[list[str], Decimal]:
    """Create shared hot accounts with a known total initial balance."""
    account_ids: list[str] = []
    initial_per_account = Decimal("100000.00")
    for idx in range(count):
        resp = requests.post(
            f"{base_url}/accounts",
            json={
                "owner_name": f"StressHot-{idx + 1}",
                "balance": str(initial_per_account),
            },
            timeout=10,
        )
        resp.raise_for_status()
        account_ids.append(resp.json()["id"])
    return account_ids, initial_per_account * count


def fetch_total_balance(base_url: str, account_ids: list[str]) -> Decimal:
    """Sum current balances of the seeded hot accounts."""
    total = Decimal("0.00")
    for account_id in account_ids:
        resp = requests.get(f"{base_url}/accounts/{account_id}", timeout=10)
        resp.raise_for_status()
        total += Decimal(str(resp.json()["balance"]))
    return total


def main() -> int:
    args = parse_args()
    base_url = args.url.rstrip("/")

    print(f"[INIT] Connecting to API at {base_url} ...")
    health = requests.get(f"{base_url}/health", timeout=10)
    health.raise_for_status()
    print(f"[INIT] Health check OK: {health.json()}")

    hot_ids, expected_total = seed_accounts(base_url, max(2, args.hot_accounts))
    print(
        f"[INIT] Seeded {len(hot_ids)} hot accounts. "
        f"Expected conserved total balance: {expected_total}"
    )
    print(
        "[INFO] Starting concurrent workload. You can now run 'docker stop crdb2' "
        "in another terminal to verify live failover!"
    )

    stop_event = threading.Event()
    stats_lock = threading.Lock()
    stats = {
        "accounts_created": 0,
        "transfers_ok": 0,
        "idempotent_replays": 0,
        "errors": 0,
        "node_hits": Counter(),
    }
    recent_keys: list[tuple[str, str, str, str]] = []

    def handle_sigint(_signum, _frame) -> None:
        print("\n[STOP] Signal received, finishing in-flight requests...")
        stop_event.set()

    signal.signal(signal.SIGINT, handle_sigint)

    def worker(worker_id: int) -> None:
        session = requests.Session()
        while not stop_event.is_set():
            op_choice = random.random()
            try:
                if op_choice < 0.25:
                    # Concurrent account insertion
                    resp = session.post(
                        f"{base_url}/accounts",
                        json={
                            "owner_name": f"StressWorker-{worker_id}-{uuid.uuid4().hex[:6]}",
                            "balance": f"{random.randint(100, 5000)}.00",
                        },
                        timeout=15,
                    )
                    if resp.status_code == 201:
                        with stats_lock:
                            stats["accounts_created"] += 1
                    else:
                        with stats_lock:
                            stats["errors"] += 1
                        print(f"[ERR] Account insert failed ({resp.status_code}): {resp.text}")

                elif op_choice < 0.90:
                    # Concurrent hot-account transfer
                    from_id, to_id = random.sample(hot_ids, 2)
                    idem_key = f"stress-{worker_id}-{uuid.uuid4()}"
                    amount = f"{random.randint(1, 50)}.00"
                    resp = session.post(
                        f"{base_url}/transfers",
                        json={
                            "idempotency_key": idem_key,
                            "from_account_id": from_id,
                            "to_account_id": to_id,
                            "amount": amount,
                        },
                        timeout=15,
                    )
                    if resp.status_code == 200:
                        body = resp.json()
                        with stats_lock:
                            stats["transfers_ok"] += 1
                            stats["node_hits"][body["node_id"]] += 1
                            if len(recent_keys) < 100:
                                recent_keys.append((idem_key, from_id, to_id, amount))
                    else:
                        with stats_lock:
                            stats["errors"] += 1
                        print(f"[ERR] Transfer failed ({resp.status_code}): {resp.text}")

                else:
                    # Idempotency replay verification
                    with stats_lock:
                        sample = random.choice(recent_keys) if recent_keys else None
                    if sample is None:
                        continue
                    idem_key, from_id, to_id, amount = sample
                    resp = session.post(
                        f"{base_url}/transfers",
                        json={
                            "idempotency_key": idem_key,
                            "from_account_id": from_id,
                            "to_account_id": to_id,
                            "amount": amount,
                        },
                        timeout=15,
                    )
                    if resp.status_code == 200 and resp.json().get("idempotent_replay") is True:
                        with stats_lock:
                            stats["idempotent_replays"] += 1
                    else:
                        with stats_lock:
                            stats["errors"] += 1
                        print(f"[ERR] Replay check failed ({resp.status_code}): {resp.text}")

            except requests.RequestException as exc:
                with stats_lock:
                    stats["errors"] += 1
                print(f"[ERR] HTTP request exception in worker {worker_id}: {exc}")

    threads = [
        threading.Thread(target=worker, args=(idx + 1,), daemon=True)
        for idx in range(args.threads)
    ]
    start_time = time.monotonic()
    for t in threads:
        t.start()

    try:
        while not stop_event.is_set():
            time.sleep(2.0)
            elapsed = time.monotonic() - start_time
            if args.duration > 0 and elapsed >= args.duration:
                stop_event.set()
                break

            retry_info = {}
            serving_node = "?"
            try:
                node_resp = requests.get(f"{base_url}/stats/nodes", timeout=5)
                if node_resp.status_code == 200:
                    node_json = node_resp.json()
                    serving_node = node_json.get("serving_node_id", "?")
                    retry_info = node_json.get("retry_metrics", {})
            except requests.RequestException:
                pass

            with stats_lock:
                node_dist = dict(sorted(stats["node_hits"].items()))
                print(
                    f"[t={elapsed:5.1f}s] inserts={stats['accounts_created']} | "
                    f"transfers={stats['transfers_ok']} | replays={stats['idempotent_replays']} | "
                    f"errors={stats['errors']} | nodes={node_dist} | "
                    f"40001_retries={retry_info.get('serialization_retries', '?')} | "
                    f"failovers={retry_info.get('failover_retries', '?')} | "
                    f"probe_node={serving_node}"
                )
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=5.0)

    final_total = fetch_total_balance(base_url, hot_ids)
    conserved = final_total == expected_total
    print("\n=== Final Stress & Failover Summary ===")
    print(f"Accounts created   : {stats['accounts_created']}")
    print(f"Transfers completed: {stats['transfers_ok']}")
    print(f"Idempotent replays : {stats['idempotent_replays']}")
    print(f"Errors             : {stats['errors']}")
    print(f"Serving node hits  : {dict(sorted(stats['node_hits'].items()))}")
    print(f"Balance conserved  : {conserved} (expected={expected_total}, actual={final_total})")

    try:
        final_stats = requests.get(f"{base_url}/stats/nodes", timeout=5).json()
        print(f"Cluster node stats : {final_stats['nodes']}")
        print(f"Retry metrics      : {final_stats['retry_metrics']}")
    except requests.RequestException as exc:
        print(f"Could not fetch final cluster node stats: {exc}")

    return 0 if (stats["errors"] == 0 and conserved) else 1


if __name__ == "__main__":
    sys.exit(main())
