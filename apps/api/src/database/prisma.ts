/**
 * Prisma client singleton.
 * All engines share one connection pool.
 */

import { PrismaClient } from '@prisma/client';
import { config } from '../config/index.js';

declare global {
  // eslint-disable-next-line no-var
  var __prisma: PrismaClient | undefined;
}

function createPrismaClient() {
  return new PrismaClient({
    log:
      config.api.nodeEnv === 'development'
        ? [{ emit: 'stdout', level: 'warn' }, { emit: 'stdout', level: 'error' }]
        : [{ emit: 'stdout', level: 'error' }],
    datasources: {
      db: { url: config.database.url },
    },
  });
}

// Singleton: reuse across hot reloads in dev
export const prisma: PrismaClient =
  global.__prisma ?? (global.__prisma = createPrismaClient());

export async function connectDatabase(): Promise<void> {
  await prisma.$connect();
}

export async function disconnectDatabase(): Promise<void> {
  await prisma.$disconnect();
}
