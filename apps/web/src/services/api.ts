const BASE = '';

export async function fetchJSON(path: string) {
  const res = await fetch(BASE + path);
  if (!res.ok) throw new Error(`API error ${res.status}`);
  return res.json();
}

export async function postJSON(path: string, body?: unknown) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!res.ok) throw new Error(`API error ${res.status}`);
  return res.json().catch(() => null);
}

export async function deleteJSON(path: string) {
  const res = await fetch(BASE + path, { method: 'DELETE' });
  if (!res.ok) throw new Error(`API error ${res.status}`);
  return res.json().catch(() => null);
}

export const api = {
  // Dashboard
  getDashboardSummary: () => fetchJSON('/api/dashboard/summary'),
  getDashboardEvents: () => fetchJSON('/api/dashboard/events'),
  getDashboardRecovery: () => fetchJSON('/api/dashboard/recovery'),

  // Tasks
  getTasks: (status?: string) => fetchJSON('/api/tasks' + (status ? `?status=${status}` : '')),
  getTask: (id: string) => fetchJSON(`/api/tasks/${id}`),
  getTaskAttempts: (id: string) => fetchJSON(`/api/tasks/${id}/attempts`),
  getTaskResult: (id: string) => fetchJSON(`/api/tasks/${id}/result`),
  getTaskAssignments: (id: string) => fetchJSON(`/api/tasks/${id}/assignments`),
  getTaskRecovery: (id: string) => fetchJSON(`/api/recovery/${id}`),

  // Queue
  getQueue: () => fetchJSON('/api/queue'),
  getQueueStats: () => fetchJSON('/api/queue/stats'),

  // Workers
  getWorkers: () => fetchJSON('/api/workers'),
  getWorker: (id: string) => fetchJSON(`/api/workers/${id}`),
  registerWorker: (data: unknown) => postJSON('/api/workers/register', data),
  deleteWorker: (id: string) => deleteJSON(`/api/workers/${id}`),
  simulateWorkerFailure: (id: string) => postJSON(`/api/workers/${id}/simulate-failure`),

  // Recovery
  getRecoveryHistory: () => fetchJSON('/api/recovery/history'),

  // Demo controls
  submitTask: (type: string) => postJSON('/api/demo/submit-task', { type }),
  submitCustomTask: (data: unknown) => postJSON('/api/tasks', data),
};
