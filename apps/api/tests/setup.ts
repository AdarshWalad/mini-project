/**
 * Test setup — configure environment before tests run.
 */
import 'dotenv/config';
import { beforeAll, afterAll } from 'vitest';
import { connectDatabase, disconnectDatabase } from '../src/database/prisma.js';
import { e2Engine } from '../src/engines/e2-worker-coordination/engine.js';
import { e3Engine } from '../src/engines/e3-failure-recovery/engine.js';

beforeAll(async () => {
  await connectDatabase();
  e2Engine.onWorkerUnavailable(async (event) => {
    await e3Engine.handleWorkerUnavailable(event);
  });
});

afterAll(async () => {
  await disconnectDatabase();
});
