import {
  DEFAULT_BASE_RETRY_DELAY_MS,
  DEFAULT_MAX_RETRY_DELAY_MS,
} from './constants.js';
import type { RetryBackoffOptions } from './interfaces.js';

/**
 * Computes capped exponential backoff (`base * 2^(attempt - 1)`) with optional
 * equal jitter (`[0.5 * cap, 1.0 * cap]`) so transient broker outages neither
 * hammer the broker in lockstep nor starve retries down to 0ms.
 */
export function computeRetryDelayMs(
  attempt: number,
  options: RetryBackoffOptions = {},
  randomFn: () => number = Math.random,
): number {
  const baseDelayMs = Math.max(1, options.baseDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS);
  const maxDelayMs = Math.max(baseDelayMs, options.maxDelayMs ?? DEFAULT_MAX_RETRY_DELAY_MS);
  const jitter = options.jitter ?? true;

  const exponent = Math.max(0, attempt - 1);
  const uncapped = baseDelayMs * 2 ** Math.min(exponent, 30);
  const capped = Math.min(maxDelayMs, uncapped);

  if (!jitter) {
    return Math.round(capped);
  }

  const factor = 0.5 + 0.5 * Math.min(1, Math.max(0, randomFn()));
  return Math.max(1, Math.round(capped * factor));
}
