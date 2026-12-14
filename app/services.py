"""Business logic and SQL operations for the distributed banking API."""

from __future__ import annotations

import logging
from decimal import Decimal
from uuid import UUID

import psycopg

from app.db import db_manager, execute_with_failover, metrics
from app.schemas import (
    AccountCreate,
    AccountListResponse,
    AccountResponse,
    HealthResponse,
    NodeStatItem,
    NodeStatsResponse,
    TransferCreate,
    TransferListResponse,
    TransferResponse,
)

logger = logging.getLogger("banking.services")


class DomainError(Exception):
    """Base class for client/domain validation errors (HTTP 4xx, never retried)."""

    def __init__(self, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


class NotFoundError(DomainError):
    """Raised when a requested resource does not exist."""

    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=404)


class InsufficientFundsError(DomainError):
    """Raised when the source account balance is lower than the transfer amount."""

    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=400)


def _fetch_serving_node_id(conn: psycopg.Connection) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT crdb_internal.node_id() AS node_id")
        row = cur.fetchone()
        return int(row["node_id"])


def get_health() -> HealthResponse:
    """Verify database connectivity and return the serving CockroachDB node ID."""

    def _op(conn: psycopg.Connection) -> int:
        return _fetch_serving_node_id(conn)

    node_id = execute_with_failover(_op)
    raw_stats = db_manager.pool.get_stats()
    pool_stats = {
        "pool_size": int(raw_stats.get("pool_size", 0)),
        "pool_available": int(raw_stats.get("pool_available", 0)),
        "requests_waiting": int(raw_stats.get("requests_waiting", 0)),
    }
    return HealthResponse(
        status="healthy",
        database="connected",
        serving_node_id=node_id,
        pool_stats=pool_stats,
        retry_metrics=metrics.snapshot(),
    )


def create_account(payload: AccountCreate) -> AccountResponse:
    """Create a new bank account with a UUID primary key and initial balance."""

    def _op(conn: psycopg.Connection) -> AccountResponse:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO accounts (owner_name, balance)
                VALUES (%s, %s)
                RETURNING id, owner_name, balance, created_at
                """,
                (payload.owner_name.strip(), payload.balance),
            )
            row = cur.fetchone()
        return AccountResponse(**row)

    return execute_with_failover(_op)


def list_accounts(limit: int = 50, offset: int = 0) -> AccountListResponse:
    """List accounts ordered by creation timestamp descending."""

    def _op(conn: psycopg.Connection) -> AccountListResponse:
        node_id = _fetch_serving_node_id(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, owner_name, balance, created_at
                FROM accounts
                ORDER BY created_at DESC
                LIMIT %s OFFSET %s
                """,
                (limit, offset),
            )
            rows = cur.fetchall()
        items = [AccountResponse(**row) for row in rows]
        return AccountListResponse(items=items, count=len(items), serving_node_id=node_id)

    return execute_with_failover(_op)


def get_account(account_id: UUID) -> AccountResponse:
    """Fetch a single account by UUID."""

    def _op(conn: psycopg.Connection) -> AccountResponse:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, owner_name, balance, created_at
                FROM accounts
                WHERE id = %s
                """,
                (account_id,),
            )
            row = cur.fetchone()
        if row is None:
            raise NotFoundError(f"Account {account_id} was not found.")
        return AccountResponse(**row)

    return execute_with_failover(_op)


def _get_transaction_by_idempotency_key(
    conn: psycopg.Connection, idempotency_key: str
) -> dict | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, idempotency_key, from_account_id, to_account_id,
                   amount, status, node_id, created_at
            FROM transactions
            WHERE idempotency_key = %s
            """,
            (idempotency_key,),
        )
        return cur.fetchone()


def execute_transfer(payload: TransferCreate, idempotency_key: str) -> TransferResponse:
    """Execute an atomic, idempotent balance transfer between two accounts."""
    if payload.from_account_id == payload.to_account_id:
        raise DomainError("Source and destination accounts must be different.", status_code=400)

    def _op(conn: psycopg.Connection) -> TransferResponse:
        # 1. Idempotency check inside the transaction
        existing = _get_transaction_by_idempotency_key(conn, idempotency_key)
        if existing is not None:
            return TransferResponse(**existing, idempotent_replay=True)

        # 2. Identify the CockroachDB node serving this transaction
        node_id = _fetch_serving_node_id(conn)

        # 3. Lock both accounts in deterministic UUID order to prevent deadlocks
        ordered_ids = sorted([payload.from_account_id, payload.to_account_id])
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, balance
                FROM accounts
                WHERE id = ANY(%s)
                ORDER BY id
                FOR UPDATE
                """,
                (ordered_ids,),
            )
            locked_rows = {row["id"]: row["balance"] for row in cur.fetchall()}

            if payload.from_account_id not in locked_rows:
                raise NotFoundError(f"Source account {payload.from_account_id} was not found.")
            if payload.to_account_id not in locked_rows:
                raise NotFoundError(f"Destination account {payload.to_account_id} was not found.")

            source_balance: Decimal = locked_rows[payload.from_account_id]
            if source_balance < payload.amount:
                raise InsufficientFundsError(
                    f"Insufficient funds in account {payload.from_account_id}: "
                    f"available={source_balance}, requested={payload.amount}."
                )

            # 4. Debit source (enforced by CHECK balance >= 0) and credit destination
            cur.execute(
                """
                UPDATE accounts
                SET balance = balance - %s
                WHERE id = %s AND balance >= %s
                """,
                (payload.amount, payload.from_account_id, payload.amount),
            )
            if cur.rowcount != 1:
                raise InsufficientFundsError("Concurrent balance change caused insufficient funds.")

            cur.execute(
                """
                UPDATE accounts
                SET balance = balance + %s
                WHERE id = %s
                """,
                (payload.amount, payload.to_account_id),
            )

            # 5. Record the transfer and the serving CockroachDB node_id
            cur.execute(
                """
                INSERT INTO transactions (
                    idempotency_key, from_account_id, to_account_id, amount, status, node_id
                )
                VALUES (%s, %s, %s, %s, 'COMPLETED', %s)
                RETURNING id, idempotency_key, from_account_id, to_account_id,
                          amount, status, node_id, created_at
                """,
                (
                    idempotency_key,
                    payload.from_account_id,
                    payload.to_account_id,
                    payload.amount,
                    node_id,
                ),
            )
            tx_row = cur.fetchone()

        return TransferResponse(**tx_row, idempotent_replay=False)

    try:
        return execute_with_failover(_op)
    except psycopg.errors.UniqueViolation:
        # Another concurrent request with the same idempotency_key committed first.
        # Fetch and return the original transaction record safely.
        logger.info(
            "UniqueViolation caught for idempotency_key=%s; returning original transaction.",
            idempotency_key,
        )

        def _fetch_existing(conn: psycopg.Connection) -> TransferResponse:
            row = _get_transaction_by_idempotency_key(conn, idempotency_key)
            if row is None:
                raise DomainError(
                    f"Concurrent conflict on idempotency key '{idempotency_key}'.",
                    status_code=409,
                )
            return TransferResponse(**row, idempotent_replay=True)

        return execute_with_failover(_fetch_existing)
    except psycopg.errors.CheckViolation as exc:
        raise InsufficientFundsError(f"Database constraint rejected transfer: {exc}") from exc


def list_transfers(limit: int = 50, offset: int = 0) -> TransferListResponse:
    """List recent transactions ordered by creation timestamp descending."""

    def _op(conn: psycopg.Connection) -> TransferListResponse:
        node_id = _fetch_serving_node_id(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, idempotency_key, from_account_id, to_account_id,
                       amount, status, node_id, created_at
                FROM transactions
                ORDER BY created_at DESC
                LIMIT %s OFFSET %s
                """,
                (limit, offset),
            )
            rows = cur.fetchall()
        items = [TransferResponse(**row, idempotent_replay=False) for row in rows]
        return TransferListResponse(items=items, count=len(items), serving_node_id=node_id)

    return execute_with_failover(_op)


def get_node_stats() -> NodeStatsResponse:
    """Aggregate transaction counts and volumes grouped by CockroachDB node_id."""

    def _op(conn: psycopg.Connection) -> NodeStatsResponse:
        serving_node_id = _fetch_serving_node_id(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(node_id, 0) AS node_id,
                       COUNT(*) AS transaction_count,
                       COALESCE(SUM(amount), 0.00) AS total_volume
                FROM transactions
                GROUP BY node_id
                ORDER BY node_id ASC
                """
            )
            rows = cur.fetchall()

        nodes = [
            NodeStatItem(
                node_id=int(row["node_id"]),
                transaction_count=int(row["transaction_count"]),
                total_volume=Decimal(row["total_volume"]),
            )
            for row in rows
        ]
        total_transactions = sum(item.transaction_count for item in nodes)
        return NodeStatsResponse(
            nodes=nodes,
            total_transactions=total_transactions,
            serving_node_id=serving_node_id,
            retry_metrics=metrics.snapshot(),
        )

    return execute_with_failover(_op)
