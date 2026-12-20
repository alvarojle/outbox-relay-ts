import type { BackoffOptions } from './types.js';

const DEFAULT_BASE_DELAY_MS = 1_000;
const DEFAULT_FACTOR = 2;
const DEFAULT_MAX_DELAY_MS = 60_000;
const DEFAULT_JITTER_RATIO = 0.2;

/**
 * Compute capped exponential backoff with optional symmetric jitter.
 * Attempt 1 uses baseDelayMs, attempt 2 uses baseDelayMs * factor, and so on.
 */
export function computeBackoffMs(attempt: number, options: BackoffOptions = {}): number {
  const safeAttempt = Math.max(1, Math.floor(attempt));
  const baseDelayMs = Math.max(1, options.baseDelayMs ?? DEFAULT_BASE_DELAY_MS);
  const factor = Math.max(1, options.factor ?? DEFAULT_FACTOR);
  const maxDelayMs = Math.max(baseDelayMs, options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS);
  const jitterRatio = Math.min(1, Math.max(0, options.jitterRatio ?? DEFAULT_JITTER_RATIO));
  const random = options.random ?? Math.random;

  const exponential = Math.min(maxDelayMs, baseDelayMs * Math.pow(factor, safeAttempt - 1));
  if (jitterRatio === 0) {
    return Math.round(exponential);
  }

  const spread = exponential * jitterRatio;
  const offset = (random() * 2 - 1) * spread;
  return Math.max(1, Math.round(exponential + offset));
}
