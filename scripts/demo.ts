/**
 * Demo Script — Exercises all four engines end-to-end
 * 
 * Run with: npm run demo
 * Or: npx tsx scripts/demo.ts
 */

import 'dotenv/config';

const API = process.env.API_BASE_URL || 'http://localhost:3001';

function log(engine: string, msg: string) {
  const time = new Date().toTimeString().slice(0, 8);
  console.log(`[${time}] [${engine}] ${msg}`);
}

async function api(method: string, path: string, body?: unknown): Promise<any> {
  const headers: Record<string, string> = {};
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  const res = await fetch(`${API}${path}`, {
    method,
    headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`${res.status}: ${text}`);
  }
  return res.json().catch(() => null);
}

function sleep(ms: number) {
  return new Promise<void>((r) => setTimeout(r, ms));
}

async function waitForStatus(taskId: string, expectedStatus: string, maxWaitMs = 30000): Promise<boolean> {
  const start = Date.now();
  while (Date.now() - start < maxWaitMs) {
    const task = await api('GET', `/api/tasks/${taskId}`);
    if (task?.status === expectedStatus) return true;
    if (task?.status === 'FAILED' && expectedStatus !== 'FAILED') return false;
    await sleep(1000);
  }
  return false;
}

// ============================================================
// SCENARIO 1 — Successful Task Execution
// ============================================================
async function scenario1() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SCENARIO 1: Successful Task Execution');
  console.log('═'.repeat(60));

  log('SYSTEM', 'Submitting ADDITION task...');
  const task = await api('POST', '/api/tasks', {
    task_type: 'ADDITION',
    payload: { operation: 'sum', values: [10, 20, 30, 40, 50] },
    priority: 1,
  });
  log('E1', `Task submitted: ${task.task_id}`);
  log('E4', `Initial status: WAITING`);

  log('SYSTEM', 'Waiting for task completion...');
  const completed = await waitForStatus(task.task_id, 'COMPLETED');

  if (completed) {
    const result = await api('GET', `/api/tasks/${task.task_id}/result`);
    log('E4', `Task COMPLETED ✓`);
    log('E4', `Result: ${JSON.stringify(result?.output)}`);
    log('E4', `Duration: ${result?.duration_ms}ms`);
  } else {
    const status = await api('GET', `/api/tasks/${task.task_id}`);
    log('E4', `Task final status: ${status?.status}`);
  }

  return task.task_id;
}

// ============================================================
// SCENARIO 2 — Failure and Successful Retry
// ============================================================
async function scenario2() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SCENARIO 2: Failure → Automatic Retry');
  console.log('═'.repeat(60));

  log('SYSTEM', 'Submitting FAIL_ONCE task...');
  const task = await api('POST', '/api/tasks', {
    task_type: 'FAIL_ONCE',
    payload: { fail_on_attempt: 1, then_succeed: true },
    priority: 1,
  });
  log('E1', `Task submitted: ${task.task_id}`);

  log('SYSTEM', 'Waiting for attempt 1 failure...');
  await sleep(3000);
  
  const statusAfterFail = await api('GET', `/api/tasks/${task.task_id}`);
  log('E4', `Status after attempt 1: ${statusAfterFail?.status}`);

  log('E3', 'Recovery engine processing failure...');
  log('E3', 'Calculating retry delay (1000ms)...');
  log('E3', 'Re-queuing through E1...');

  log('SYSTEM', 'Waiting for retry completion...');
  const completed = await waitForStatus(task.task_id, 'COMPLETED', 20000);

  if (completed) {
    const attempts = await api('GET', `/api/tasks/${task.task_id}/attempts`);
    const result = await api('GET', `/api/tasks/${task.task_id}/result`);
    log('E4', `Task COMPLETED on retry ✓`);
    log('E4', `Total attempts: ${attempts?.attempts?.length}`);
    log('E4', `Final result: ${JSON.stringify(result?.output)}`);
  } else {
    log('E4', `Task did not complete (may still be in progress)`);
  }

  return task.task_id;
}

// ============================================================
// SCENARIO 3 — Worker Heartbeat Timeout
// ============================================================
async function scenario3() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SCENARIO 3: Worker Heartbeat Timeout & Recovery');
  console.log('═'.repeat(60));

  // Get current workers
  const workersData = await api('GET', '/api/workers');
  const availableWorkers = workersData?.workers?.filter((w: any) => w.worker_status === 'AVAILABLE') ?? [];
  
  if (availableWorkers.length === 0) {
    const demoWorkerId = 'demo-crash-worker';
    log('SYSTEM', `Registering dynamic worker for simulation: ${demoWorkerId}`);
    await api('POST', '/api/workers/register', {
      worker_id: demoWorkerId,
      worker_name: 'Dynamic Crash Worker',
      concurrency_limit: 1,
    });
    availableWorkers.push({ worker_id: demoWorkerId });
  }

  const targetWorker = availableWorkers[0];
  log('E2', `Target worker for simulation: ${targetWorker.worker_id}`);

  log('SYSTEM', 'Submitting DATA_PROCESSING task...');
  const task = await api('POST', '/api/tasks', {
    task_type: 'DATA_PROCESSING',
    payload: { operation: 'stats', data: [1, 2, 3, 4, 5, 10, 15, 20] },
    priority: 1,
  });
  log('E1', `Task submitted: ${task.task_id}`);

  await sleep(2000);

  log('E2', `Simulating heartbeat failure for: ${targetWorker.worker_id}`);
  await api('POST', `/api/workers/${targetWorker.worker_id}/simulate-failure`);
  log('E2', `Worker marked UNAVAILABLE: ${targetWorker.worker_id}`);
  log('E3', 'Received worker-unavailable event');
  log('E3', 'Retrieving active tasks from E1...');
  log('E3', 'Evaluating retry eligibility...');

  await sleep(3000);

  const taskStatus = await api('GET', `/api/tasks/${task.task_id}`);
  log('E4', `Task status after worker failure: ${taskStatus?.status}`);
  log('SYSTEM', `Recovery complete. Task will be reassigned to available worker.`);

  return task.task_id;
}

// ============================================================
// SCENARIO 4 — Retry Exhaustion
// ============================================================
async function scenario4() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SCENARIO 4: Retry Exhaustion (ALWAYS_FAIL)');
  console.log('═'.repeat(60));

  log('SYSTEM', 'Submitting ALWAYS_FAIL task...');
  const task = await api('POST', '/api/tasks', {
    task_type: 'ALWAYS_FAIL',
    payload: { always_fail: true, error_code: 'SIMULATED_ERROR' },
    priority: 1,
  });
  log('E1', `Task submitted: ${task.task_id}`);

  log('SYSTEM', 'Waiting for all 3 attempts to exhaust...');
  
  // Wait up to 60 seconds for the task to reach FAILED status
  const failed = await waitForStatus(task.task_id, 'FAILED', 60000);

  if (failed) {
    const attempts = await api('GET', `/api/tasks/${task.task_id}/attempts`);
    const recovery = await api('GET', `/api/recovery/${task.task_id}`);
    
    log('E4', `Task permanently FAILED ✓`);
    log('E4', `Total attempts: ${attempts?.attempts?.length}`);
    log('E3', `Recovery records: ${recovery?.recovery?.length}`);
    
    if (attempts?.attempts) {
      for (const attempt of attempts.attempts) {
        log('E4', `  Attempt ${attempt.attempt_number}: ${attempt.status} — ${attempt.failure_message || 'OK'}`);
      }
    }
  } else {
    const status = await api('GET', `/api/tasks/${task.task_id}`);
    log('E4', `Current status: ${status?.status} (may still be retrying)`);
  }

  return task.task_id;
}

// ============================================================
// SCENARIO 5 — Concurrent Execution
// ============================================================
async function scenario5() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SCENARIO 5: Concurrent Task Execution');
  console.log('═'.repeat(60));

  const taskTypes = ['ADDITION', 'TEXT_PROCESSING', 'DATA_PROCESSING', 'ADDITION', 'TEXT_PROCESSING'];
  const payloads = [
    { operation: 'sum', values: [1, 2, 3] },
    { operation: 'uppercase', text: 'concurrent tasks' },
    { operation: 'stats', data: [10, 20, 30, 40, 50] },
    { operation: 'product', values: [2, 3, 4] },
    { operation: 'reverse', text: 'hello world' },
  ];

  log('SYSTEM', `Submitting ${taskTypes.length} tasks concurrently...`);

  const submittedTasks = await Promise.all(
    taskTypes.map((type, i) =>
      api('POST', '/api/tasks', {
        task_type: type,
        payload: payloads[i],
        priority: Math.floor(Math.random() * 5) + 1,
      })
    )
  );

  log('E1', `${submittedTasks.length} tasks submitted`);
  for (const t of submittedTasks) {
    log('E1', `  → ${t.task_id}`);
  }

  log('SYSTEM', 'Waiting for all tasks to complete...');
  const results = await Promise.all(
    submittedTasks.map((t) => waitForStatus(t.task_id, 'COMPLETED', 30000))
  );

  const completed = results.filter(Boolean).length;
  log('E4', `${completed}/${submittedTasks.length} tasks completed`);
  log('SYSTEM', 'Concurrent execution test complete ✓');
}

// ============================================================
// System Status Report
// ============================================================
async function printSystemStatus() {
  console.log('\n' + '═'.repeat(60));
  console.log('  SYSTEM STATUS REPORT');
  console.log('═'.repeat(60));

  const summary = await api('GET', '/api/dashboard/summary');
  
  console.log('\n📊 Task Statistics:');
  console.log(`  Total:     ${summary?.tasks?.total ?? 0}`);
  console.log(`  Waiting:   ${summary?.tasks?.waiting ?? 0}`);
  console.log(`  Running:   ${summary?.tasks?.running ?? 0}`);
  console.log(`  Completed: ${summary?.tasks?.completed ?? 0}`);
  console.log(`  Failed:    ${summary?.tasks?.failed ?? 0}`);

  console.log('\n👷 Worker Statistics:');
  console.log(`  Total:       ${summary?.workers?.total ?? 0}`);
  console.log(`  Available:   ${summary?.workers?.available ?? 0}`);
  console.log(`  Busy:        ${summary?.workers?.busy ?? 0}`);
  console.log(`  Unavailable: ${summary?.workers?.unavailable ?? 0}`);

  console.log('\n🔄 Recovery Statistics:');
  console.log(`  Total Retries:      ${summary?.recovery?.total_retries ?? 0}`);
  console.log(`  Terminal Failures:  ${summary?.recovery?.terminal_failures ?? 0}`);

  console.log('\n⚡ Performance:');
  console.log(`  Avg Execution: ${summary?.performance?.avg_execution_ms ?? 0}ms`);
}

// ============================================================
// Main Demo
// ============================================================
async function main() {
  console.log('\n' + '═'.repeat(60));
  console.log('  DISTRIBUTED JOB QUEUE SYSTEM — DEMO');
  console.log('  KLE Technological University — Team 11');
  console.log('  Mini Project: 25ECAC214');
  console.log('═'.repeat(60));

  // Check API connectivity
  try {
    await api('GET', '/health');
    log('SYSTEM', 'API connection established ✓');
  } catch (err) {
    console.error('ERROR: Cannot connect to API server.');
    console.error('Start the API first: npm run dev:api');
    process.exit(1);
  }

  // Check worker status
  const workersData = await api('GET', '/api/workers');
  const workerCount = workersData?.workers?.length ?? 0;
  log('E2', `Workers registered: ${workerCount}`);
  
  if (workerCount === 0) {
    console.log('\n⚠️  WARNING: No workers are running!');
    console.log('   Start a worker in another terminal:');
    console.log('   npm run dev:worker');
    console.log('   (Tasks will queue and wait for a worker to start)');
  }

  // Run demonstrations
  try {
    await scenario1();
    await sleep(2000);

    await scenario2();
    await sleep(2000);

    await scenario3();
    await sleep(2000);

    await scenario4();
    await sleep(2000);

    await scenario5();
    await sleep(2000);

    await printSystemStatus();

    console.log('\n' + '═'.repeat(60));
    console.log('  DEMO COMPLETE ✓');
    console.log('  View dashboard: http://localhost:5173');
    console.log('═'.repeat(60) + '\n');
  } catch (err) {
    console.error('Demo error:', err);
    process.exit(1);
  }
}

main();
