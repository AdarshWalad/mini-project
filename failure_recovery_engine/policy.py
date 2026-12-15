"""
Retry policy, failure classification, and backoff calculator for Failure Recovery Engine.
Implements bounded exponential backoff with optional jitter and deterministic clock integration.
"""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.models import FailureDetails


@dataclass(frozen=True)
class RetryDecision:
    """The outcome of evaluating retry policy for a failed task attempt."""
    should_retry: bool
    is_terminal: bool
    next_attempt: Optional[int]
    delay_seconds: float
    available_at: Optional[datetime]
    reason: str


class BackoffCalculator:
    """Calculates exponential backoff delay with optional jitter."""

    @staticmethod
    def calculate_delay(
        failed_attempt_number: int,
        config: RecoveryConfig,
        random_factor: Optional[float] = None,
    ) -> float:
        """
        Calculates delay in seconds based on failed attempt number (1-based).
        
        Formula:
          base_delay = initial_backoff * (multiplier ** (failed_attempt - 1))
          capped_delay = min(base_delay, max_backoff)
        
        Example with initial=1s, multiplier=2:
          - Failed attempt 1 -> delay = 1.0 * (2^0) = 1.0s
          - Failed attempt 2 -> delay = 1.0 * (2^1) = 2.0s
          - Failed attempt 3 -> delay = 1.0 * (2^2) = 4.0s (up to max_backoff)
        """
        if failed_attempt_number < 1:
            failed_attempt_number = 1

        exponent = failed_attempt_number - 1
        base_delay = config.initial_backoff_seconds * (config.backoff_multiplier ** exponent)
        capped_delay = min(base_delay, config.max_backoff_seconds)

        if not config.enable_jitter:
            return float(capped_delay)

        # Apply jitter: +/- (jitter_ratio * delay)
        # Using uniform factor [-1.0, 1.0]
        factor = random_factor if random_factor is not None else random.uniform(-1.0, 1.0)
        jitter = capped_delay * config.jitter_ratio * factor
        final_delay = max(0.0, capped_delay + jitter)
        return round(final_delay, 4)


class FailureClassifier:
    """Classifies task failures as retryable or non-retryable."""

    @staticmethod
    def is_retryable(failure: FailureDetails, config: RecoveryConfig) -> bool:
        """
        Determines whether an error is eligible for retry.
        Priority:
          1. Explicit failure.retryable flag if provided.
          2. Check against non-retryable error code registry.
          3. Check against retryable error code registry.
          4. Default fallback: False (safe non-retry for unknown errors).
        """
        if failure.retryable is not None:
            return failure.retryable

        code = failure.code.strip().upper()
        if code in config.non_retryable_error_codes:
            return False

        if code in config.retryable_error_codes:
            return True

        # Default fallback
        return False


class RetryPolicy:
    """Evaluates retry rules and schedules the next execution attempt."""

    def __init__(self, config: RecoveryConfig):
        self.config = config
        self.calculator = BackoffCalculator()
        self.classifier = FailureClassifier()

    def evaluate(
        self,
        failed_attempt_number: int,
        failure: FailureDetails,
        now: datetime,
    ) -> RetryDecision:
        """
        Evaluates failure and determines if retry is warranted.
        
        Rules:
          - If failure is not retryable -> TERMINAL_FAILURE (no retry)
          - If failed_attempt >= max_attempts -> TERMINAL_FAILURE (max attempts exhausted)
          - Otherwise -> RETRY_SCHEDULED with calculated backoff
        """
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        # 1. Check retry eligibility of the failure cause
        if not self.classifier.is_retryable(failure, self.config):
            return RetryDecision(
                should_retry=False,
                is_terminal=True,
                next_attempt=None,
                delay_seconds=0.0,
                available_at=None,
                reason=f"NON_RETRYABLE_FAILURE: {failure.code} - {failure.message}",
            )

        # 2. Check total attempt limits
        next_attempt = failed_attempt_number + 1
        if next_attempt > self.config.max_attempts:
            return RetryDecision(
                should_retry=False,
                is_terminal=True,
                next_attempt=None,
                delay_seconds=0.0,
                available_at=None,
                reason=f"MAX_ATTEMPTS_EXCEEDED: Completed {failed_attempt_number} of {self.config.max_attempts} allowed attempts",
            )

        # 3. Calculate exponential backoff delay
        delay = self.calculator.calculate_delay(failed_attempt_number, self.config)
        available_at = now + timedelta(seconds=delay)

        return RetryDecision(
            should_retry=True,
            is_terminal=False,
            next_attempt=next_attempt,
            delay_seconds=delay,
            available_at=available_at,
            reason=f"RETRYABLE_FAILURE: {failure.code} (Scheduling attempt {next_attempt}/{self.config.max_attempts} in {delay:.2f}s)",
        )
