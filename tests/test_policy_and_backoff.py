"""
Unit tests for RetryPolicy, BackoffCalculator, and FailureClassifier.
"""

from datetime import datetime, timezone
import pytest

from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.models import FailureDetails
from failure_recovery_engine.policy import (
    BackoffCalculator,
    FailureClassifier,
    RetryPolicy,
)


def test_failure_classifier_priorities():
    config = RecoveryConfig()

    # 1. Explicit retryable flag takes precedence
    explicit_retry = FailureDetails(code="INVALID_INPUT", message="Bad input", retryable=True)
    assert FailureClassifier.is_retryable(explicit_retry, config) is True

    explicit_no_retry = FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout", retryable=False)
    assert FailureClassifier.is_retryable(explicit_no_retry, config) is False

    # 2. Known non-retryable codes
    non_retry = FailureDetails(code="INVALID_INPUT", message="Bad input", retryable=None)
    assert FailureClassifier.is_retryable(non_retry, config) is False

    # 3. Known retryable codes
    retry = FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout", retryable=None)
    assert FailureClassifier.is_retryable(retry, config) is True

    worker_lost = FailureDetails(code="WORKER_CRASH", message="Crashed", retryable=None)
    assert FailureClassifier.is_retryable(worker_lost, config) is True

    # 4. Unknown code defaults to False
    unknown = FailureDetails(code="UNKNOWN_ERROR_XYZ", message="Mystery error", retryable=None)
    assert FailureClassifier.is_retryable(unknown, config) is False


def test_backoff_calculator_with_jitter():
    config = RecoveryConfig(
        initial_backoff_seconds=2.0,
        backoff_multiplier=2.0,
        max_backoff_seconds=20.0,
        enable_jitter=True,
        jitter_ratio=0.1,  # +/- 10%
    )

    # Base for attempt 1 (failed attempt 1 -> next is 2) is 2.0s
    # With jitter factor = 1.0 -> 2.0 + 2.0*0.1*1.0 = 2.2s
    delay_max = BackoffCalculator.calculate_delay(1, config, random_factor=1.0)
    assert delay_max == 2.2

    # With jitter factor = -1.0 -> 2.0 - 2.0*0.1*1.0 = 1.8s
    delay_min = BackoffCalculator.calculate_delay(1, config, random_factor=-1.0)
    assert delay_min == 1.8


def test_retry_policy_custom_limits():
    # Test custom max_attempts = 5
    config = RecoveryConfig(max_attempts=5)
    policy = RetryPolicy(config)
    now = datetime(2026, 10, 23, 16, 0, 0, tzinfo=timezone.utc)
    failure = FailureDetails(code="EXECUTION_TIMEOUT", message="Timeout")

    # Attempt 1 -> 2
    d1 = policy.evaluate(1, failure, now)
    assert d1.should_retry is True
    assert d1.next_attempt == 2

    # Attempt 4 -> 5 (allowed)
    d4 = policy.evaluate(4, failure, now)
    assert d4.should_retry is True
    assert d4.next_attempt == 5

    # Attempt 5 -> 6 (exhausted)
    d5 = policy.evaluate(5, failure, now)
    assert d5.should_retry is False
    assert d5.is_terminal is True
    assert d5.next_attempt is None
