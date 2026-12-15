"""
Configuration management for the Failure Recovery Engine (E3).
Provides configurable policies for retries, backoff, jitter, failure classification,
and storage options.
"""

from typing import Optional, Set
from pydantic import BaseModel, Field


class RecoveryConfig(BaseModel):
    """Configuration settings for E3 Recovery Engine."""

    # Retry Policy Defaults (as specified in Section 5, Step 5)
    max_attempts: int = Field(default=3, description="Maximum execution attempts including the initial attempt")
    initial_backoff_seconds: float = Field(default=1.0, description="Initial delay in seconds for 1st retry")
    backoff_multiplier: float = Field(default=2.0, description="Multiplier for exponential backoff")
    max_backoff_seconds: float = Field(default=30.0, description="Upper bound on backoff delay")

    # Jitter settings
    enable_jitter: bool = Field(default=False, description="Add randomized jitter to avoid thundering herd")
    jitter_ratio: float = Field(default=0.1, description="Fraction of delay to vary (+/-) when jitter is enabled")

    # Downstream communication resilience (E1 / E4 calls)
    downstream_max_retries: int = Field(default=3, description="Max retries when downstream E1/E4 call fails")
    downstream_retry_delay_seconds: float = Field(default=0.1, description="Delay between downstream retry attempts")

    # Explicit failure classifications
    retryable_error_codes: Set[str] = Field(
        default_factory=lambda: {
            "EXECUTION_TIMEOUT",
            "WORKER_CRASH",
            "HEARTBEAT_TIMEOUT",
            "NETWORK_ERROR",
            "CONNECTION_RESET",
            "OUT_OF_MEMORY_TRANSIENT",
            "WORKER_LOST",
            "IO_TIMEOUT",
            "DATABASE_UNAVAILABLE",
        },
        description="Set of error codes that are eligible for retry",
    )

    non_retryable_error_codes: Set[str] = Field(
        default_factory=lambda: {
            "INVALID_INPUT",
            "SCHEMA_VALIDATION_ERROR",
            "SYNTAX_ERROR",
            "PERMISSION_DENIED",
            "UNAUTHORIZED",
            "DIVISION_BY_ZERO",
            "MALFORMED_TASK_PAYLOAD",
            "TASK_REJECTED",
        },
        description="Set of error codes that immediately trigger terminal failure",
    )

    # Persistence configuration
    sqlite_db_path: Optional[str] = Field(
        default=":memory:",
        description="SQLite database path for durable recovery logs and deduplication. Use ':memory:' for transient/test.",
    )
