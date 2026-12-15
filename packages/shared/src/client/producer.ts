/**
 * Producer API Client
 * 
 * Provides an HTTP client interface for producers to submit tasks,
 * query status, query attempt history, and retrieve final results.
 * Producers NEVER insert directly into the database.
 */

import type {
  TaskSubmitRequest,
  TaskSubmitResponse,
  TaskStatusRecord,
  TaskAttemptRecord,
  TaskResultRecord,
  TaskType,
} from '../types/index.js';

export interface ProducerClientConfig {
  baseUrl: string;
  timeoutMs?: number;
}

export class TaskProducerClient {
  private baseUrl: string;
  private timeoutMs: number;

  constructor(config: ProducerClientConfig) {
    this.baseUrl = config.baseUrl.replace(/\/$/, '');
    this.timeoutMs = config.timeoutMs ?? 10000;
  }

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), this.timeoutMs);

    try {
      const response = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: { 'Content-Type': 'application/json' },
        body: body ? JSON.stringify(body) : undefined,
        signal: controller.signal,
      });

      if (!response.ok) {
        const errorText = await response.text();
        throw new Error(`ProducerClient error (${response.status}): ${errorText}`);
      }

      return (await response.json()) as T;
    } finally {
      clearTimeout(timeout);
    }
  }

  /**
   * Submit a new task to the central broker.
   * Accepts idempotency key to guarantee at-least-once submission deduplication.
   */
  async submitTask(
    taskType: TaskType,
    payload: Record<string, unknown>,
    options?: {
      priority?: number;
      idempotencyKey?: string;
      delayMs?: number;
    }
  ): Promise<TaskSubmitResponse> {
    return this.request<TaskSubmitResponse>('POST', '/api/tasks', {
      task_type: taskType,
      payload,
      priority: options?.priority ?? 5,
      idempotency_key: options?.idempotencyKey,
      delay_ms: options?.delayMs ?? 0,
    });
  }

  /**
   * Query the authoritative task status from E4.
   */
  async getTaskStatus(taskId: string): Promise<TaskStatusRecord> {
    return this.request<TaskStatusRecord>('GET', `/api/tasks/${taskId}`);
  }

  /**
   * Query chronological attempt history for a task from E4.
   */
  async getTaskAttempts(taskId: string): Promise<TaskAttemptRecord[]> {
    const data = await this.request<{ attempts: TaskAttemptRecord[] }>('GET', `/api/tasks/${taskId}/attempts`);
    return data.attempts;
  }

  /**
   * Retrieve the final result once a task reaches COMPLETED status.
   */
  async getTaskResult(taskId: string): Promise<TaskResultRecord> {
    return this.request<TaskResultRecord>('GET', `/api/tasks/${taskId}/result`);
  }

  /**
   * Helper: Poll for completion with bounded timeout.
   */
  async waitForResult(taskId: string, timeoutMs = 30000, pollIntervalMs = 1000): Promise<TaskResultRecord> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const status = await this.getTaskStatus(taskId);
      if (status.status === 'COMPLETED') {
        return this.getTaskResult(taskId);
      }
      if (status.status === 'FAILED') {
        throw new Error(`Task ${taskId} terminally failed`);
      }
      await new Promise((r) => setTimeout(r, pollIntervalMs));
    }
    throw new Error(`Task ${taskId} timed out after ${timeoutMs}ms waiting for completion`);
  }
}
