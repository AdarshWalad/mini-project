/**
 * Structured logger using pino.
 * Each engine has its own child logger with engine identifier.
 */

import pino from 'pino';
import { config } from '../config/index.js';

export const rootLogger = pino({
  level: config.log.level,
  transport: {
    target: 'pino-pretty',
    options: {
      colorize: true,
      translateTime: 'HH:MM:ss',
      ignore: 'pid,hostname',
      messageFormat: '[{engine}] {msg}',
    },
  },
  base: {
    pid: process.pid,
  },
});

export function createEngineLogger(engine: string) {
  return rootLogger.child({ engine });
}

export const loggers = {
  system: createEngineLogger('SYSTEM'),
  e1: createEngineLogger('E1'),
  e2: createEngineLogger('E2'),
  e3: createEngineLogger('E3'),
  e4: createEngineLogger('E4'),
  api: createEngineLogger('API'),
  outbox: createEngineLogger('OUTBOX'),
} as const;
