"""Database connection pool, CockroachDB transaction retry logic, and failover handling."""

from __future__ import annotations

import logging
import random
import threading
import time
from typing import Callable, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from app.config import settings

logger = logging.getLogger("banking.db")

T = TypeVar("T")


class RetryMetrics:
    """Thread-safe in-memory counters for database retries and node failovers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.serialization_retries: int = 0
        self.failover_retries: int = 0

    def inc_serialization_retry(self) -> int:
        with self._lock:
            self.serialization_retries += 1
            return self.serialization_retries

    def inc_failover_retry(self) -> int:
        with self._lock:
            self.failover_retries += 1
            return self.failover_retries

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "serialization_retries": self.serialization_retries,
                "failover_retries": self.failover_retries,
            }


metrics = RetryMetrics()


class DatabaseManager:
    """Manages the psycopg3 connection pool lifecycle."""

    def __init__(self) -> None:
        self._pool: ConnectionPool | None = None

    def open(self) -> None:
        """Initialize and open the psycopg3 connection pool."""
        if self._pool is not None:
            return
        logger.info("Opening CockroachDB connection pool to %s", settings.database_url)
        self._pool = ConnectionPool(
            conninfo=settings.database_url,
            min_size=settings.pool_min_size,
            max_size=settings.pool_max_size,
            timeout=settings.pool_timeout,
            max_lifetime=300.0,
            max_idle=60.0,
            check=ConnectionPool.check_connection,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "connect_timeout": 5,
            },
            open=True,
        )
        self._pool.wait(timeout=15.0)
        logger.info("CockroachDB connection pool ready (min=%d, max=%d).", settings.pool_min_size, settings.pool_max_size)

    def close(self) -> None:
        """Close the psycopg3 connection pool."""
        if self._pool is not None:
            logger.info("Closing CockroachDB connection pool.")
            self._pool.close()
            self._pool = None

    @property
    def pool(self) -> ConnectionPool:
        """Return the active connection pool or raise if uninitialized."""
        if self._pool is None:
            raise RuntimeError("Database connection pool is not initialized.")
        return self._pool


db_manager = DatabaseManager()


def run_transaction(
    conn: psycopg.Connection,
    op: Callable[[psycopg.Connection], T],
    max_retries: int = settings.max_retries,
    base_delay_ms: int = settings.base_retry_delay_ms,
    max_delay_ms: int = settings.max_retry_delay_ms,
) -> T:
    """Execute a transactional operation with CockroachDB 40001 serialization retry logic.

    Follows CockroachDB's official psycopg3 retry pattern using ``with conn.transaction():``
    and exponential backoff with full jitter on ``SerializationFailure`` (SQLSTATE 40001).
    """
    attempt = 0
    while True:
        attempt += 1
        try:
            with conn.transaction():
                return op(conn)
        except psycopg.errors.SerializationFailure as exc:
            total = metrics.inc_serialization_retry()
            if attempt > max_retries:
                logger.error(
                    "Transaction failed after %d serialization retry attempts (SQLSTATE %s): %s",
                    max_retries,
                    exc.sqlstate,
                    exc,
                )
                raise

            # Exponential backoff with jitter (capped at max_delay_ms)
            exp_backoff_ms = min(max_delay_ms, base_delay_ms * (2 ** (attempt - 1)))
            jitter_ms = random.uniform(0, exp_backoff_ms)
            sleep_seconds = jitter_ms / 1000.0

            logger.warning(
                "SerializationFailure (SQLSTATE 40001) on attempt %d/%d [total=%d]. "
                "Retrying in %.3fs... (%s)",
                attempt,
                max_retries,
                total,
                sleep_seconds,
                str(exc).splitlines()[0],
            )
            time.sleep(sleep_seconds)


def execute_with_failover(
    op: Callable[[psycopg.Connection], T],
    max_failover_attempts: int = settings.max_failover_attempts,
) -> T:
    """Acquire a connection from the pool and run ``op`` inside ``run_transaction``.

    Handles node crashes and dropped TCP sockets (``OperationalError``, ``InterfaceError``,
    and transient ``PoolTimeout``) by discarding the broken connection and acquiring a fresh
    connection routed by HAProxy to a healthy CockroachDB node.
    """
    pool = db_manager.pool
    for failover_attempt in range(1, max_failover_attempts + 1):
        conn: psycopg.Connection | None = None
        try:
            with pool.connection() as conn:
                return run_transaction(conn, op)
        except (psycopg.OperationalError, psycopg.InterfaceError, PoolTimeout) as exc:
            total = metrics.inc_failover_retry()
            # Ensure broken connection is closed so the pool will not reuse it
            if conn is not None and not conn.closed:
                try:
                    conn.close()
                except Exception:
                    pass

            if failover_attempt >= max_failover_attempts:
                logger.error(
                    "Database failover exhausted after %d attempts: %s",
                    max_failover_attempts,
                    exc,
                )
                raise

            backoff = min(1.0, 0.1 * (2 ** (failover_attempt - 1))) + random.uniform(0.0, 0.05)
            logger.warning(
                "Connection failover triggered (attempt %d/%d, total=%d) due to %s: %s. "
                "Acquiring fresh connection from pool in %.3fs...",
                failover_attempt,
                max_failover_attempts,
                total,
                type(exc).__name__,
                str(exc).splitlines()[0] if str(exc) else "connection lost",
                backoff,
            )
            time.sleep(backoff)

    raise RuntimeError("Unreachable failover loop exit.")
