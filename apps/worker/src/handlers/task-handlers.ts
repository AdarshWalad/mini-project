/**
 * Task Handlers — Actual task execution logic.
 * 
 * Each handler receives a payload and returns a result.
 * FAIL_ONCE and ALWAYS_FAIL implement controlled failure behavior.
 */

export interface TaskHandlerResult {
  output: unknown;
  duration_ms: number;
}

export class TaskHandlers {
  // Track per-task-id attempts for FAIL_ONCE behavior
  private failOnceTracker = new Map<string, number>();

  /**
   * ADDITION — Adds numerical values from an array.
   */
  async handleAddition(payload: Record<string, unknown>, taskId: string): Promise<TaskHandlerResult> {
    const start = Date.now();
    const values = payload.values as number[];
    const operation = payload.operation as string;

    if (!Array.isArray(values)) {
      throw new Error('INVALID_INPUT: payload.values must be an array of numbers');
    }

    let result: number;
    switch (operation) {
      case 'sum':
        result = values.reduce((a, b) => a + b, 0);
        break;
      case 'product':
        result = values.reduce((a, b) => a * b, 1);
        break;
      case 'max':
        result = Math.max(...values);
        break;
      case 'min':
        result = Math.min(...values);
        break;
      default:
        result = values.reduce((a, b) => a + b, 0);
    }

    // Simulate small execution time
    await sleep(100 + Math.random() * 400);

    return {
      output: { operation, values, result, computed_at: new Date().toISOString() },
      duration_ms: Date.now() - start,
    };
  }

  /**
   * TEXT_PROCESSING — Processes or transforms text strings.
   */
  async handleTextProcessing(payload: Record<string, unknown>, taskId: string): Promise<TaskHandlerResult> {
    const start = Date.now();
    const operation = payload.operation as string;
    const text = payload.text as string;

    if (typeof text !== 'string') {
      throw new Error('INVALID_INPUT: payload.text must be a string');
    }

    let result: string;
    switch (operation) {
      case 'uppercase':
        result = text.toUpperCase();
        break;
      case 'lowercase':
        result = text.toLowerCase();
        break;
      case 'reverse':
        result = text.split('').reverse().join('');
        break;
      case 'word_count':
        result = String(text.split(/\s+/).length);
        break;
      case 'capitalize':
        result = text.replace(/\b\w/g, (c) => c.toUpperCase());
        break;
      default:
        result = text.toUpperCase();
    }

    await sleep(50 + Math.random() * 200);

    return {
      output: { operation, input: text, result, computed_at: new Date().toISOString() },
      duration_ms: Date.now() - start,
    };
  }

  /**
   * DATA_PROCESSING — Processes structured data.
   */
  async handleDataProcessing(payload: Record<string, unknown>, taskId: string): Promise<TaskHandlerResult> {
    const start = Date.now();
    const operation = payload.operation as string;
    const data = payload.data as number[];

    if (!Array.isArray(data)) {
      throw new Error('INVALID_INPUT: payload.data must be an array');
    }

    let result: unknown;
    switch (operation) {
      case 'filter':
        const predicate = payload.predicate as string;
        result = data.filter((n) =>
          predicate === 'even' ? n % 2 === 0 : predicate === 'odd' ? n % 2 !== 0 : true
        );
        break;
      case 'sort':
        result = [...data].sort((a, b) => a - b);
        break;
      case 'stats':
        const sorted = [...data].sort((a, b) => a - b);
        const mean = data.reduce((a, b) => a + b, 0) / data.length;
        result = {
          count: data.length,
          sum: data.reduce((a, b) => a + b, 0),
          mean: mean,
          min: sorted[0],
          max: sorted[sorted.length - 1],
          median: sorted[Math.floor(sorted.length / 2)],
        };
        break;
      case 'transform':
        result = data.map((n) => n * 2);
        break;
      default:
        result = data;
    }

    await sleep(200 + Math.random() * 800);

    return {
      output: { operation, input_count: data.length, result, computed_at: new Date().toISOString() },
      duration_ms: Date.now() - start,
    };
  }

  /**
   * FAIL_ONCE — Fails on the first attempt, succeeds on subsequent attempts.
   * Uses taskId as the key to track attempts across worker restarts
   * (note: across restarts this resets — use attemptNumber instead).
   */
  async handleFailOnce(
    payload: Record<string, unknown>,
    taskId: string,
    attemptNumber: number
  ): Promise<TaskHandlerResult> {
    const start = Date.now();
    const failOnAttempt = (payload.fail_on_attempt as number) ?? 1;

    await sleep(200 + Math.random() * 300);

    if (attemptNumber <= failOnAttempt) {
      throw new Error(`EXECUTION_TIMEOUT: Intentional failure on attempt ${attemptNumber} (will succeed from attempt ${failOnAttempt + 1})`);
    }

    return {
      output: {
        message: `Succeeded on attempt ${attemptNumber} after failing ${failOnAttempt} time(s)`,
        task_id: taskId,
        attempt_number: attemptNumber,
        computed_at: new Date().toISOString(),
      },
      duration_ms: Date.now() - start,
    };
  }

  /**
   * ALWAYS_FAIL — Fails on every attempt to demonstrate retry exhaustion.
   */
  async handleAlwaysFail(
    payload: Record<string, unknown>,
    taskId: string,
    attemptNumber: number
  ): Promise<TaskHandlerResult> {
    await sleep(100 + Math.random() * 200);
    const errorCode = (payload.error_code as string) ?? 'SIMULATED_ERROR';
    throw new Error(`${errorCode}: Task ${taskId} intentionally fails on every attempt (attempt ${attemptNumber})`);
  }

  /**
   * Route to the appropriate handler based on task type.
   */
  async execute(
    taskType: string,
    payload: Record<string, unknown>,
    taskId: string,
    attemptNumber: number
  ): Promise<TaskHandlerResult> {
    switch (taskType) {
      case 'ADDITION':
        return this.handleAddition(payload, taskId);
      case 'TEXT_PROCESSING':
        return this.handleTextProcessing(payload, taskId);
      case 'DATA_PROCESSING':
        return this.handleDataProcessing(payload, taskId);
      case 'FAIL_ONCE':
        return this.handleFailOnce(payload, taskId, attemptNumber);
      case 'ALWAYS_FAIL':
        return this.handleAlwaysFail(payload, taskId, attemptNumber);
      default:
        throw new Error(`UNSUPPORTED_OPERATION: Unknown task type: ${taskType}`);
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
