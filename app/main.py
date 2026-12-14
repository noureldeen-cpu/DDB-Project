"""FastAPI entrypoint for the Distributed Banking Transfer System."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Header, Query, status
from fastapi.responses import JSONResponse

from app import services
from app.config import settings
from app.db import db_manager
from app.schemas import (
    AccountCreate,
    AccountListResponse,
    AccountResponse,
    HealthResponse,
    NodeStatsResponse,
    TransferCreate,
    TransferListResponse,
    TransferResponse,
)

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("banking.api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Initialize the database pool on startup and close it on shutdown."""
    db_manager.open()
    try:
        yield
    finally:
        db_manager.close()


app = FastAPI(
    title="Distributed Banking Transfer System",
    description=(
        "Production-structured REST API demonstrating CockroachDB (v23.1) serializable "
        "transactions, SQLSTATE 40001 retry logic, idempotent transfers, and HAProxy "
        "round-robin load balancing with automatic node failover."
    ),
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.exception_handler(services.DomainError)
async def domain_error_handler(_, exc: services.DomainError) -> JSONResponse:
    """Convert domain errors into clean JSON HTTP responses."""
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.message})


@app.get(
    "/health",
    response_model=HealthResponse,
    tags=["Cluster & Health"],
    summary="Check API health and serving CockroachDB node",
)
def health_check() -> HealthResponse:
    """Return API status, pool metrics, retry counters, and the CockroachDB node ID serving this query."""
    return services.get_health()


@app.post(
    "/accounts",
    response_model=AccountResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Accounts"],
    summary="Create a new bank account",
)
def create_account(payload: AccountCreate) -> AccountResponse:
    """Create a new account with a distributed UUID primary key and non-negative initial balance."""
    return services.create_account(payload)


@app.get(
    "/accounts",
    response_model=AccountListResponse,
    tags=["Accounts"],
    summary="List bank accounts",
)
def list_accounts(
    limit: int = Query(default=50, ge=1, le=500, description="Maximum number of accounts to return."),
    offset: int = Query(default=0, ge=0, description="Number of accounts to skip."),
) -> AccountListResponse:
    """List bank accounts ordered by creation timestamp descending."""
    return services.list_accounts(limit=limit, offset=offset)


@app.get(
    "/accounts/{account_id}",
    response_model=AccountResponse,
    tags=["Accounts"],
    summary="Get account details by ID",
)
def get_account(account_id: UUID) -> AccountResponse:
    """Retrieve a single bank account by its UUID."""
    return services.get_account(account_id)


@app.post(
    "/transfers",
    response_model=TransferResponse,
    status_code=status.HTTP_200_OK,
    tags=["Transfers"],
    summary="Execute an atomic, idempotent transfer",
)
def create_transfer(
    payload: TransferCreate,
    idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key"),
) -> TransferResponse:
    """Transfer funds atomically between two accounts.

    Requires an idempotency key via either the JSON body ``idempotency_key`` field
    or the ``Idempotency-Key`` HTTP header. Replaying the same key returns the
    original transaction without re-debiting or re-crediting balances.
    """
    resolved_key = (payload.idempotency_key or idempotency_key_header or "").strip()
    if not resolved_key:
        raise services.DomainError(
            "An idempotency key must be provided in 'idempotency_key' or the 'Idempotency-Key' header.",
            status_code=422,
        )
    return services.execute_transfer(payload, resolved_key)


@app.get(
    "/transfers",
    response_model=TransferListResponse,
    tags=["Transfers"],
    summary="List recent transfers",
)
def list_transfers(
    limit: int = Query(default=50, ge=1, le=500, description="Maximum number of transfers to return."),
    offset: int = Query(default=0, ge=0, description="Number of transfers to skip."),
) -> TransferListResponse:
    """List recent transfer transactions ordered by creation timestamp descending."""
    return services.list_transfers(limit=limit, offset=offset)


@app.get(
    "/stats/nodes",
    response_model=NodeStatsResponse,
    tags=["Cluster & Health"],
    summary="Inspect transaction distribution across CockroachDB nodes",
)
def node_stats() -> NodeStatsResponse:
    """Return transaction counts and transfer volumes grouped by serving CockroachDB node_id."""
    return services.get_node_stats()
