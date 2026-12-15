import { useState, useMemo, useCallback } from 'react';
import clsx from 'clsx';
import { X } from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';
import { StatusBadge } from '../components/StatusBadge';

type Status = 'ALL' | 'WAITING' | 'RUNNING' | 'COMPLETED' | 'FAILED';
const FILTER_BUTTONS: Status[] = ['ALL', 'WAITING', 'RUNNING', 'COMPLETED', 'FAILED'];

function fmt(d: string | null | undefined) {
  if (!d) return '—';
  return new Date(d).toLocaleString();
}

function TaskDetail({ taskId, onClose }: { taskId: string; onClose: () => void }) {
  const { data: task } = usePolling(
    useMemo(() => () => api.getTask(taskId), [taskId]),
    3000
  );
  const { data: attempts } = usePolling(
    useMemo(() => () => api.getTaskAttempts(taskId), [taskId]),
    3000
  );
  const { data: result } = usePolling(
    useMemo(() => () => api.getTaskResult(taskId).catch(() => null), [taskId]),
    3000
  );
  const { data: recovery } = usePolling(
    useMemo(() => () => api.getTaskRecovery(taskId).catch(() => null), [taskId]),
    3000
  );

  const t = task as any;
  const attemptList: any[] = Array.isArray(attempts) ? attempts : (attempts as any)?.attempts ?? [];
  const recoveryList: any[] = Array.isArray(recovery)
    ? recovery
    : (recovery as any)?.recovery ?? (recovery as any)?.records ?? [];

  return (
    <div className="flex flex-col h-full border-l border-slate-800 bg-slate-900 w-96 flex-shrink-0 overflow-y-auto">
      <div className="flex items-center justify-between border-b border-slate-800 px-5 py-4">
        <p className="text-sm font-semibold text-slate-200">Task Detail</p>
        <button onClick={onClose} className="text-slate-500 hover:text-slate-200">
          <X size={16} />
        </button>
      </div>
      {!t ? (
        <p className="p-5 text-sm text-slate-400 animate-pulse">Loading…</p>
      ) : (
        <div className="flex flex-col gap-5 p-5">
          {/* Basic info */}
          <div className="flex flex-col gap-2 text-xs">
            <div className="flex justify-between">
              <span className="text-slate-500">ID</span>
              <span className="font-mono text-slate-300 break-all text-right max-w-56">{t.task_id ?? t.id}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Type</span>
              <span className="text-slate-300">{t.task_type ?? t.type}</span>
            </div>
            <div className="flex justify-between items-center">
              <span className="text-slate-500">Status</span>
              <StatusBadge status={t.status} />
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Created</span>
              <span className="text-slate-400">{fmt(t.created_at)}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Updated</span>
              <span className="text-slate-400">{fmt(t.updated_at)}</span>
            </div>
          </div>

          {/* Payload */}
          {t.payload && (
            <div>
              <p className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-500">Payload</p>
              <pre className="rounded-lg bg-slate-950 p-3 text-xs text-slate-300 overflow-x-auto">
                {JSON.stringify(t.payload, null, 2)}
              </pre>
            </div>
          )}

          {/* Attempts */}
          {attemptList.length > 0 && (
            <div>
              <p className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-500">Attempt History</p>
              <div className="flex flex-col gap-2">
                {attemptList.map((a: any, i: number) => (
                  <div key={i} className="rounded-lg border border-slate-800 bg-slate-950 p-3 text-xs">
                    <div className="flex justify-between mb-1">
                      <span className="text-slate-400">Attempt #{a.attempt_number ?? i + 1}</span>
                      <StatusBadge status={a.status ?? a.outcome ?? 'UNKNOWN'} />
                    </div>
                    {a.worker_id && <p className="text-slate-500">Worker: {String(a.worker_id).slice(0, 12)}…</p>}
                    {a.started_at && <p className="text-slate-500">Started: {fmt(a.started_at)}</p>}
                    {a.completed_at && <p className="text-slate-500">Ended: {fmt(a.completed_at)}</p>}
                    {a.error_message && <p className="text-red-400 mt-1 break-words">{a.error_message}</p>}
                  </div>
                ))}
              </div>
            </div>
          )}

          {/* Result */}
          {result && (
            <div>
              <p className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-500">Result</p>
              <pre className="rounded-lg bg-slate-950 p-3 text-xs text-slate-300 overflow-x-auto">
                {JSON.stringify(result, null, 2)}
              </pre>
            </div>
          )}

          {/* Recovery */}
          {recoveryList.length > 0 && (
            <div>
              <p className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-500">Recovery</p>
              <div className="flex flex-col gap-2">
                {recoveryList.map((r: any, i: number) => (
                  <div key={i} className="rounded-lg border border-slate-800 bg-slate-950 p-3 text-xs">
                    <div className="flex justify-between mb-1">
                      <StatusBadge status={r.outcome ?? 'UNKNOWN'} />
                      <span className="text-slate-500">{r.failure_code ?? '—'}</span>
                    </div>
                    {r.retry_delay_ms != null && <p className="text-slate-400">Delay: {r.retry_delay_ms} ms</p>}
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export function TasksPage() {
  const [filter, setFilter] = useState<Status>('ALL');
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);

  const fetcher = useCallback(
    () => api.getTasks(filter === 'ALL' ? undefined : filter),
    [filter]
  );

  const { data, loading } = usePolling(fetcher, 2000);

  const tasks: any[] = Array.isArray(data) ? data : (data as any)?.tasks ?? [];

  return (
    <div className="flex h-full overflow-hidden">
      {/* Main panel */}
      <div className="flex flex-1 flex-col gap-4 overflow-auto p-6">
        <h2 className="text-lg font-semibold text-slate-100">Tasks</h2>

        {/* Filter buttons */}
        <div className="flex gap-2">
          {FILTER_BUTTONS.map((s) => (
            <button
              key={s}
              onClick={() => setFilter(s)}
              className={clsx(
                'rounded-lg px-3 py-1.5 text-xs font-medium border transition-colors',
                filter === s
                  ? 'bg-blue-600 border-blue-500 text-white'
                  : 'bg-slate-800 border-slate-700 text-slate-400 hover:text-slate-200'
              )}
            >
              {s}
            </button>
          ))}
        </div>

        {/* Table */}
        <div className="rounded-xl border border-slate-800 bg-slate-900 overflow-hidden">
          {loading && tasks.length === 0 ? (
            <p className="p-6 text-sm text-slate-400 animate-pulse">Loading tasks…</p>
          ) : tasks.length === 0 ? (
            <p className="p-6 text-sm text-slate-500">No tasks found.</p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-slate-800 bg-slate-950/50">
                    {['Task ID', 'Type', 'Status', 'Worker', 'Attempt', 'Created', 'Updated'].map((h) => (
                      <th key={h} className="px-4 py-3 text-left text-xs font-semibold uppercase tracking-wider text-slate-500">
                        {h}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {tasks.map((t: any, i: number) => {
                    const id = t.task_id ?? t.id;
                    return (
                      <tr
                        key={id ?? i}
                        onClick={() => setSelectedTaskId(String(id))}
                        className={clsx(
                          'border-b border-slate-800/50 cursor-pointer transition-colors',
                          selectedTaskId === String(id)
                            ? 'bg-blue-900/20'
                            : 'hover:bg-slate-800/30'
                        )}
                      >
                        <td className="px-4 py-3 font-mono text-xs text-slate-300">
                          {String(id ?? '').slice(0, 12)}…
                        </td>
                        <td className="px-4 py-3 text-slate-300">{t.task_type ?? t.type ?? '—'}</td>
                        <td className="px-4 py-3"><StatusBadge status={t.status ?? 'UNKNOWN'} /></td>
                        <td className="px-4 py-3 font-mono text-xs text-slate-400">
                          {t.worker_id ? String(t.worker_id).slice(0, 10) + '…' : '—'}
                        </td>
                        <td className="px-4 py-3 text-slate-300">{t.attempt_number ?? t.attempt ?? '—'}</td>
                        <td className="px-4 py-3 text-xs text-slate-400">{fmt(t.created_at)}</td>
                        <td className="px-4 py-3 text-xs text-slate-400">{fmt(t.updated_at)}</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>

      {/* Detail panel */}
      {selectedTaskId && (
        <TaskDetail taskId={selectedTaskId} onClose={() => setSelectedTaskId(null)} />
      )}
    </div>
  );
}
