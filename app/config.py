"""Application configuration loaded from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Configuration values for database connectivity and retry behavior."""

    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://root@localhost:26257/bank?sslmode=disable",
    )
    pool_min_size: int = int(os.getenv("DB_POOL_MIN_SIZE", "4"))
    pool_max_size: int = int(os.getenv("DB_POOL_MAX_SIZE", "25"))
    pool_timeout: float = float(os.getenv("DB_POOL_TIMEOUT", "10.0"))
    max_retries: int = int(os.getenv("TX_MAX_RETRIES", "10"))
    base_retry_delay_ms: int = int(os.getenv("TX_BASE_RETRY_DELAY_MS", "25"))
    max_retry_delay_ms: int = int(os.getenv("TX_MAX_RETRY_DELAY_MS", "2000"))
    max_failover_attempts: int = int(os.getenv("DB_MAX_FAILOVER_ATTEMPTS", "5"))
    log_level: str = os.getenv("LOG_LEVEL", "INFO")


settings = Settings()
