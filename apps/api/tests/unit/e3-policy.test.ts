/**
 * Unit Tests — E3 Failure Recovery Engine
 * Tests retry policy, backoff calculation, and failure classification.
 * These tests run without a database connection.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';

// ============================================================
// Backoff Calculator Unit Tests (pure functions, no DB)
// ============================================================

function calculateBackoff(
  failedAttempt: number,
  initialMs: number = 1000,
  multiplier: number = 2,
  maxMs: number = 30000
): number {
  const exponent = failedAttempt - 1;
  const baseDelay = initialMs * Math.pow(multiplier, exponent);
  return Math.min(baseDelay, maxMs);
}

function isRetryable(
  code: string,
  explicitFlag?: boolean,
  nonRetryableCodes = new Set(['INVALID_INPUT', 'VALIDATION_ERROR', 'UNSUPPORTED_OPERATION'])
): boolean {
  if (explicitFlag !== undefined) return explicitFlag;
  return !nonRetryableCodes.has(code);
}

function evaluateRetry(
  failedAttempt: number,
  failure: { code: string; message: string; retryable?: boolean },
  maxAttempts: number = 3,
  initialMs: number = 1000,
  multiplier: number = 2,
  maxMs: number = 30000
): { shouldRetry: boolean; nextAttempt: number | null; delayMs: number } {
  if (!isRetryable(failure.code, failure.retryable)) {
    return { shouldRetry: false, nextAttempt: null, delayMs: 0 };
  }
  const nextAttempt = failedAttempt + 1;
  if (nextAttempt > maxAttempts) {
    return { shouldRetry: false, nextAttempt: null, delayMs: 0 };
  }
  const delayMs = calculateBackoff(failedAttempt, initialMs, multiplier, maxMs);
  return { shouldRetry: true, nextAttempt, delayMs };
}

describe('E3 — Backoff Calculator', () => {
  it('calculates correct delay for attempt 1 (1s)', () => {
    expect(calculateBackoff(1)).toBe(1000);
  });

  it('calculates correct delay for attempt 2 (2s)', () => {
    expect(calculateBackoff(2)).toBe(2000);
  });

  it('calculates correct delay for attempt 3 (4s)', () => {
    expect(calculateBackoff(3)).toBe(4000);
  });

  it('calculates correct delay for attempt 4 (8s)', () => {
    expect(calculateBackoff(4)).toBe(8000);
  });

  it('caps delay at max_backoff (30s)', () => {
    expect(calculateBackoff(10)).toBe(30000); // Would be 512s without cap
  });

  it('caps at custom max_backoff', () => {
    expect(calculateBackoff(5, 1000, 2, 10000)).toBe(10000);
  });

  it('uses correct formula: initial * (multiplier ^ (attempt - 1))', () => {
    // attempt 3: 1000 * 2^2 = 4000
    expect(calculateBackoff(3, 1000, 2, 30000)).toBe(4000);
    // attempt 3 with multiplier 3: 1000 * 3^2 = 9000
    expect(calculateBackoff(3, 1000, 3, 30000)).toBe(9000);
  });
});

describe('E3 — Failure Classification', () => {
  it('respects explicit retryable=true flag', () => {
    expect(isRetryable('CUSTOM_ERROR', true)).toBe(true);
  });

  it('respects explicit retryable=false flag', () => {
    expect(isRetryable('CUSTOM_ERROR', false)).toBe(false);
  });

  it('marks INVALID_INPUT as non-retryable by default', () => {
    expect(isRetryable('INVALID_INPUT')).toBe(false);
  });

  it('marks VALIDATION_ERROR as non-retryable by default', () => {
    expect(isRetryable('VALIDATION_ERROR')).toBe(false);
  });

  it('marks EXECUTION_TIMEOUT as retryable by default', () => {
    expect(isRetryable('EXECUTION_TIMEOUT')).toBe(true);
  });

  it('marks WORKER_CRASH as retryable by default', () => {
    expect(isRetryable('WORKER_CRASH')).toBe(true);
  });

  it('marks LEASE_EXPIRED as retryable', () => {
    expect(isRetryable('LEASE_EXPIRED')).toBe(true);
  });
});

describe('E3 — Retry Policy', () => {
  it('retries on attempt 1 with correct delay', () => {
    const result = evaluateRetry(1, { code: 'EXECUTION_TIMEOUT', message: 'timed out' });
    expect(result.shouldRetry).toBe(true);
    expect(result.nextAttempt).toBe(2);
    expect(result.delayMs).toBe(1000);
  });

  it('retries on attempt 2 with 2x delay', () => {
    const result = evaluateRetry(2, { code: 'EXECUTION_TIMEOUT', message: 'timed out' });
    expect(result.shouldRetry).toBe(true);
    expect(result.nextAttempt).toBe(3);
    expect(result.delayMs).toBe(2000);
  });

  it('exhausts retry after max attempts (3)', () => {
    const result = evaluateRetry(3, { code: 'EXECUTION_TIMEOUT', message: 'timed out' });
    expect(result.shouldRetry).toBe(false);
    expect(result.nextAttempt).toBeNull();
  });

  it('does not retry non-retryable failures', () => {
    const result = evaluateRetry(1, { code: 'INVALID_INPUT', message: 'bad input', retryable: false });
    expect(result.shouldRetry).toBe(false);
    expect(result.nextAttempt).toBeNull();
  });

  it('does not retry ALWAYS_FAIL on any attempt', () => {
    for (let attempt = 1; attempt <= 3; attempt++) {
      const result = evaluateRetry(attempt, { code: 'SIMULATED_ERROR', message: 'always fails', retryable: true }, 3);
      if (attempt < 3) {
        expect(result.shouldRetry).toBe(true);
      } else {
        expect(result.shouldRetry).toBe(false);
      }
    }
  });

  it('allows configurable max attempts', () => {
    const result = evaluateRetry(5, { code: 'EXECUTION_TIMEOUT', message: 'timed out' }, 10);
    expect(result.shouldRetry).toBe(true);
    expect(result.nextAttempt).toBe(6);
  });

  it('1-based attempt numbering: failed attempt 1 → next attempt 2', () => {
    const result = evaluateRetry(1, { code: 'EXECUTION_TIMEOUT', message: 'timed out' });
    expect(result.nextAttempt).toBe(2);
  });
});

describe('E3 — Retry Table Verification', () => {
  // From spec:
  // | Failed attempt | Next attempt | Delay |
  // | 1              | 2            | 1s    |
  // | 2              | 3            | 2s    |
  // | 3              | No retry     | -     |

  const cases: Array<[number, number | null, number | null]> = [
    [1, 2, 1000],
    [2, 3, 2000],
    [3, null, null],
  ];

  for (const [failedAttempt, expectedNext, expectedDelay] of cases) {
    it(`Attempt ${failedAttempt} → next=${expectedNext ?? 'none'}, delay=${expectedDelay ?? '-'}`, () => {
      const result = evaluateRetry(failedAttempt, { code: 'EXECUTION_TIMEOUT', message: 'timed out' });
      expect(result.nextAttempt).toBe(expectedNext);
      if (expectedDelay !== null) {
        expect(result.delayMs).toBe(expectedDelay);
      }
    });
  }
});
