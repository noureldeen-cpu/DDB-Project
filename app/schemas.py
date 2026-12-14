"""Pydantic schemas for request validation and Swagger UI documentation."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class HealthResponse(BaseModel):
    """API and CockroachDB cluster health status."""

    status: str = Field(..., examples=["healthy"])
    database: str = Field(..., examples=["connected"])
    serving_node_id: int = Field(..., examples=[1])
    pool_stats: dict[str, int]
    retry_metrics: dict[str, int]


class AccountCreate(BaseModel):
    """Payload to create a new bank account."""

    owner_name: str = Field(..., min_length=1, max_length=120, examples=["Alice Johnson"])
    balance: Decimal = Field(
        default=Decimal("0.00"),
        ge=Decimal("0.00"),
        decimal_places=2,
        examples=["1000.00"],
    )


class AccountResponse(BaseModel):
    """Bank account representation."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    owner_name: str
    balance: Decimal
    created_at: datetime


class AccountListResponse(BaseModel):
    """Paginated list of bank accounts."""

    items: list[AccountResponse]
    count: int
    serving_node_id: int


class TransferCreate(BaseModel):
    """Payload to execute an atomic, idempotent money transfer."""

    idempotency_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description=(
            "Unique client-generated idempotency key. May also be supplied via the "
            "Idempotency-Key HTTP header."
        ),
        examples=["tx-2026-0001"],
    )
    from_account_id: UUID = Field(..., description="UUID of the source account to debit.")
    to_account_id: UUID = Field(..., description="UUID of the destination account to credit.")
    amount: Decimal = Field(
        ...,
        gt=Decimal("0.00"),
        decimal_places=2,
        description="Positive transfer amount with up to 2 decimal places.",
        examples=["50.00"],
    )


class TransferResponse(BaseModel):
    """Recorded money transfer transaction."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    idempotency_key: str
    from_account_id: UUID
    to_account_id: UUID
    amount: Decimal
    status: str
    node_id: int
    created_at: datetime
    idempotent_replay: bool = Field(
        default=False,
        description="True when this response was replayed from an existing idempotency key.",
    )


class TransferListResponse(BaseModel):
    """Paginated list of recent transfers."""

    items: list[TransferResponse]
    count: int
    serving_node_id: int


class NodeStatItem(BaseModel):
    """Aggregated transaction distribution for a single CockroachDB node."""

    node_id: int
    transaction_count: int
    total_volume: Decimal


class NodeStatsResponse(BaseModel):
    """Cluster-wide transaction distribution grouped by CockroachDB node_id."""

    nodes: list[NodeStatItem]
    total_transactions: int
    serving_node_id: int
    retry_metrics: dict[str, int]
