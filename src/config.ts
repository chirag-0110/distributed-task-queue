export const config = {
  redis: {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379'),
    password: process.env.REDIS_PASSWORD || undefined,
    db: parseInt(process.env.REDIS_DB || '0'),
  },
  server: {
    port: parseInt(process.env.PORT || '3000'),
    host: '0.0.0.0',
  },
  queue: {
    keyPrefix: 'dtq',
    defaultPollInterval: 1000,
    defaultLockDuration: 30000,
    defaultJobTimeout: 60000,
    defaultMaxRetries: 3,
    metricsRetention: 3600, // 1 hour in seconds
    completedJobTTL: 86400, // 24 hours in seconds
  },
} as const;
