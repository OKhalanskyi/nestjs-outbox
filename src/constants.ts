export const OUTBOX_OPTIONS = Symbol('OUTBOX_OPTIONS');
export const OUTBOX_STORE = Symbol('OUTBOX_STORE');
export const OUTBOX_TRANSPORT = Symbol('OUTBOX_TRANSPORT');

export const DEFAULT_TABLE_NAME = 'outbox_messages';
export const DEFAULT_BATCH_SIZE = 50;
export const DEFAULT_POLL_INTERVAL_MS = 1_000;
export const DEFAULT_LEASE_TTL_MS = 30_000;
export const DEFAULT_MAX_ATTEMPTS = 8;
export const DEFAULT_BASE_RETRY_DELAY_MS = 1_000;
export const DEFAULT_MAX_RETRY_DELAY_MS = 300_000;
