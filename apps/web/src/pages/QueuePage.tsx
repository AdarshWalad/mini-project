import { useMemo } from 'react';
import { Layers } from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';
import { StatusBadge } from '../components/StatusBadge';
import { MetricCard } from '../components/MetricCard';

function formatDate(d: string | null | undefined) {
  if (!d) return '—';
  return new Date(d).toLocaleString();
}

function isDelayed(availableAt: string | null | undefined) {
  if (!availableAt) return false;
  return new Date(availableAt) > new Date();
}

export function QueuePage() {
  const { data: queueData, loading } = usePolling(
    useMemo(() => api.getQueue, []),
    2000
  );
  const { data: statsData } = usePolling(
    useMemo(() => api.getQueueStats, []),
    2000
  );

  const items: any[] = Array.isArray(queueData)
    ? queueData
    : (queueData as any)?.queue ?? (queueData as any)?.items ?? [];
  const stats: any = statsData ?? {};

  return (
    <div className="flex flex-col gap-6 p-6">
      <h2 className="text-lg font-semibold text-slate-100">Queue</h2>

      {/* Stats bar */}
      <div className="grid grid-cols-3 gap-3">
        <MetricCard title="Queue Depth"  value={stats.depth      ?? items.length} icon={<Layers size={18}/>} accent="purple" />
        <MetricCard title="Waiting"      value={stats.waiting    ?? '—'}           icon={<Layers size={18}/>} accent="yellow" />
        <MetricCard title="Dispatched"   value={stats.dispatched ?? '—'}           icon={<Layers size={18}/>} accent="blue"   />
      </div>

      {/* Table */}
      <div className="rounded-xl border border-slate-800 bg-slate-900 overflow-hidden">
        {loading && items.length === 0 ? (
          <p className="p-6 text-sm text-slate-400 animate-pulse">Loading queue…</p>
        ) : items.length === 0 ? (
          <p className="p-6 text-sm text-slate-500">Queue is empty.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b border-slate-800 bg-slate-950/50">
                  {['Task ID', 'Type', 'Priority', 'Attempt', 'Status', 'Available At', 'Created At'].map((h) => (
                    <th key={h} className="px-4 py-3 text-left text-xs font-semibold uppercase tracking-wider text-slate-500">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {items.map((item: any, i: number) => (
                  <tr key={item.task_id ?? item.id ?? i} className="border-b border-slate-800/50 hover:bg-slate-800/30 transition-colors">
                    <td className="px-4 py-3 font-mono text-xs text-slate-300">{String(item.task_id ?? item.id ?? '').slice(0, 12)}…</td>
                    <td className="px-4 py-3 text-slate-300">{item.task_type ?? item.type ?? '—'}</td>
                    <td className="px-4 py-3 text-slate-300">{item.priority ?? '—'}</td>
                    <td className="px-4 py-3 text-slate-300">{item.attempt_number ?? item.attempt ?? '—'}</td>
                    <td className="px-4 py-3">
                      <div className="flex items-center gap-2">
                        <StatusBadge status={item.status ?? 'WAITING'} />
                        {isDelayed(item.available_at) && (
                          <span className="inline-flex items-center rounded px-1.5 py-0.5 text-xs font-medium bg-purple-500/20 text-purple-300 border border-purple-500/30">
                            Delayed
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="px-4 py-3 text-xs text-slate-400">{formatDate(item.available_at)}</td>
                    <td className="px-4 py-3 text-xs text-slate-400">{formatDate(item.created_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
