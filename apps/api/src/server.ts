/**
 * Main server entry point.
 * Initializes all four engines and starts the Fastify API server.
 */

import path from 'path';
import dotenv from 'dotenv';
dotenv.config();
dotenv.config({ path: path.resolve(process.cwd(), '../../.env') });
dotenv.config({ path: path.resolve(process.cwd(), '../.env') });
dotenv.config({ path: path.resolve(process.cwd(), '.env') });
import Fastify from 'fastify';
import cors from '@fastify/cors';
import { config } from './config/index.js';
import { connectDatabase } from './database/prisma.js';
import { loggers } from './database/logger.js';
import { registerRoutes } from './routes/index.js';
import { e1Engine } from './engines/e1-job-queue/engine.js';
import { e2Engine } from './engines/e2-worker-coordination/engine.js';
import { e3Engine } from './engines/e3-failure-recovery/engine.js';
import { e4Engine } from './engines/e4-result-status/engine.js';

const log = loggers.system;

async function bootstrap() {
  log.info({ operation: 'bootstrap' }, 'Distributed Job Queue System starting...');

  // 1. Connect to database
  log.info({ operation: 'bootstrap' }, 'Connecting to PostgreSQL...');
  await connectDatabase();
  log.info({ operation: 'bootstrap', outcome: 'connected' }, 'Database connected');

  // 2. Initialize engines (order matters: E4 first, then E2, E1, E3)
  log.info({ engine: 'E4', operation: 'init' }, 'E4 Result & Status Engine initializing...');
  // E4 is stateless — no init needed beyond DB connection
  log.info({ engine: 'E4', operation: 'init', outcome: 'ready' }, 'E4 Result & Status Engine initialized');

  log.info({ engine: 'E2', operation: 'init' }, 'E2 Worker Coordination Engine initializing...');
  e2Engine.startMonitor();
  log.info({ engine: 'E2', operation: 'init', outcome: 'ready' }, 'E2 Worker Coordination Engine initialized');

  // Connect E2's worker-unavailable events to E3
  e2Engine.onWorkerUnavailable(async (event) => {
    log.info({ worker_id: event.worker_id, operation: 'workerUnavailable' },
      `E2 → E3: Worker unavailable event: ${event.worker_id}`);
    await e3Engine.handleWorkerUnavailable(event);
  });

  log.info({ engine: 'E1', operation: 'init' }, 'E1 Job Queue Engine initializing...');
  e1Engine.startDispatcher();
  log.info({ engine: 'E1', operation: 'init', outcome: 'ready' }, 'E1 Job Queue & Dispatch Engine initialized');

  log.info({ engine: 'E3', operation: 'init' }, 'E3 Failure Recovery Engine initializing...');
  // Resume any pending recoveries from before restart
  const resumed = await e3Engine.resumePendingRecoveries();
  if (resumed > 0) {
    log.info({ engine: 'E3', resumed, operation: 'startup_recovery' },
      `E3 resumed ${resumed} pending recovery operations`);
  }
  // Start outbox processor for lease-expired events from E1
  e3Engine.startOutboxProcessor();
  log.info({ engine: 'E3', operation: 'init', outcome: 'ready' }, 'E3 Failure Recovery Engine initialized');

  // 3. Create Fastify server
  const fastify = Fastify({
    logger: false, // We use pino directly
    trustProxy: true,
  });

  // CORS
  await fastify.register(cors, {
    origin: config.api.corsOrigin,
    methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization'],
  });

  // Register all routes
  await registerRoutes(fastify);

  // Global error handler
  fastify.setErrorHandler((error: any, request, reply) => {
    log.error({ error, url: request.url, method: request.method }, `Unhandled error: ${error.message}`);
    reply.status(500).send({
      error: 'Internal server error',
      message: config.api.nodeEnv === 'development' ? error.message : 'An error occurred',
    });
  });

  // 4. Start listening
  const address = await fastify.listen({
    port: config.api.port,
    host: config.api.host,
  });

  log.info(
    { port: config.api.port, host: config.api.host, operation: 'startup', outcome: 'listening' },
    `API server listening at ${address}`
  );

  log.info({ operation: 'startup' }, '');
  log.info({ operation: 'startup' }, '═══════════════════════════════════════════════════════');
  log.info({ operation: 'startup' }, ' Distributed Job Queue & Task Processing System');
  log.info({ operation: 'startup' }, ' KLE Technological University — Team 11 Mini Project');
  log.info({ operation: 'startup' }, '═══════════════════════════════════════════════════════');
  log.info({ operation: 'startup' }, ` API:       http://localhost:${config.api.port}`);
  log.info({ operation: 'startup' }, ` Dashboard: http://localhost:5173`);
  log.info({ operation: 'startup' }, ` DB Studio: npm run db:studio`);
  log.info({ operation: 'startup' }, '═══════════════════════════════════════════════════════');

  // 5. Graceful shutdown
  const shutdown = async () => {
    log.info({ operation: 'shutdown' }, 'Shutting down gracefully...');
    e1Engine.stopDispatcher();
    e2Engine.stopMonitor();
    await fastify.close();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

bootstrap().catch((err) => {
  console.error('Fatal error during startup:', err);
  process.exit(1);
});
