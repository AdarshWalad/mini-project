/**
 * Producer API Client Demonstration
 * 
 * Demonstrates a producer submitting tasks, querying status,
 * retrieving attempts, and getting results via HTTP API.
 */

import { TaskProducerClient } from '../packages/shared/src/client/producer.js';

const API_URL = process.env.API_BASE_URL || 'http://localhost:3001';

async function main() {
  console.log('='.repeat(60));
  console.log('  PRODUCER API CLIENT DEMONSTRATION');
  console.log('  Connecting to:', API_URL);
  console.log('='.repeat(60));

  const client = new TaskProducerClient({ baseUrl: API_URL });

  // 1. Submit a task with idempotency key
  const idempotencyKey = `prod-key-${Date.now()}`;
  console.log('\n[1] Submitting ADDITION task with idempotency key:', idempotencyKey);
  const submission = await client.submitTask(
    'ADDITION',
    { operation: 'sum', values: [15, 30, 45, 60] },
    { priority: 2, idempotencyKey }
  );
  console.log('    Task Accepted:', submission);

  // 2. Demonstrate durable idempotency by submitting again
  console.log('\n[2] Resubmitting same task (testing deduplication)...');
  const duplicateSubmission = await client.submitTask(
    'ADDITION',
    { operation: 'sum', values: [15, 30, 45, 60] },
    { priority: 2, idempotencyKey }
  );
  console.log('    Returned same task ID:', duplicateSubmission.task_id === submission.task_id ? '✓ YES' : '✗ NO');

  // 3. Query initial task status
  console.log('\n[3] Querying initial authoritative status from E4...');
  const status = await client.getTaskStatus(submission.task_id);
  console.log(`    Status: ${status.status} | Current Attempt: ${status.current_attempt}`);

  // 4. Query attempts
  console.log('\n[4] Querying attempt history...');
  const attempts = await client.getTaskAttempts(submission.task_id);
  console.log(`    Total recorded attempts: ${attempts.length}`);

  console.log('\n[5] Producer client demonstration completed successfully ✓');
}

main().catch((err) => {
  console.error('Producer error:', err.message);
  process.exit(1);
});
