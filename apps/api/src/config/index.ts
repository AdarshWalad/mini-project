/**
 * Application configuration loaded from environment variables.
 * All engines read from this central config.
 */

export const config = {
  // Server
  api: {
    port: parseInt(process.env.API_PORT || '3001'),
    host: process.env.API_HOST || '0.0.0.0',
    corsOrigin: process.env.CORS_ORIGIN || 'http://localhost:5173',
    nodeEnv: process.env.NODE_ENV || 'development',
    demoMode: process.env.DEMO_MODE === 'true',
  },

  // Database
  database: {
    url: process.env.DATABASE_URL || '',
  },

  // E2 Worker Coordination
  worker: {
    heartbeatTimeoutMs: parseInt(process.env.HEARTBEAT_TIMEOUT_MS || '10000'),
    monitorIntervalMs: parseInt(process.env.WORKER_MONITOR_INTERVAL_MS || '2000'),
    defaultConcurrency: parseInt(process.env.WORKER_CONCURRENCY || '3'),
    heartbeatIntervalMs: parseInt(process.env.HEARTBEAT_INTERVAL_MS || '3000'),
  },

  // E1 Dispatch
  dispatch: {
    intervalMs: parseInt(process.env.DISPATCH_INTERVAL_MS || '1000'),
    leaseTimeoutMs: parseInt(process.env.LEASE_TIMEOUT_MS || '30000'),
    leaseRenewalIntervalMs: parseInt(process.env.LEASE_RENEWAL_INTERVAL_MS || '5000'),
  },

  // E3 Recovery
  recovery: {
    maxAttempts: parseInt(process.env.MAX_ATTEMPTS || '3'),
    initialBackoffMs: parseInt(process.env.INITIAL_BACKOFF_MS || '1000'),
    backoffMultiplier: parseFloat(process.env.BACKOFF_MULTIPLIER || '2'),
    maxBackoffMs: parseInt(process.env.MAX_BACKOFF_MS || '30000'),
    enableJitter: process.env.ENABLE_JITTER === 'true',
  },

  // Logging
  log: {
    level: process.env.LOG_LEVEL || 'info',
  },
} as const;

export type Config = typeof config;
