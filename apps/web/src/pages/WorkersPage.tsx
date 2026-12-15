import { useMemo } from 'react';
import clsx from 'clsx';
import { Users, UserCheck, UserCog, UserX } from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';
import { StatusBadge } from '../components/StatusBadge';
import { MetricCard } from '../components/MetricCard';

function relativeTime(dateStr: string | null | undefined): { label: string; stale: boolean } {
  if (!dateStr) return { label: '—', stale: false };
  const diff = (Date.now() - new Date(dateStr).getTime()) / 1000;
  const stale = diff > 10;
  if (diff < 60) return { label: `${Math.floor(diff)}s ago`, stale };
  if (diff < 3600) return { label: `${Math.floor(diff / 60)}m ago`, stale };
  return { label: `${Math.floor(diff / 3600)}h ago`, stale };
}

const DOT_COLOR: Record<string, string> = {
  AVAILABLE:    'bg-green-400',
  BUSY:         'bg-blue-400',
  UNAVAILABLE:  'bg-orange-400',
  DISCONNECTED: 'bg-red-400',
};

export function WorkersPage() {
  const { data, loading } = usePolling(
    useMemo(() => api.getWorkers, []),
    2000
  );

  const workers: any[] = Array.isArray(data) ? data : (data as any)?.workers ?? [];

  const counts = workers.reduce(
    (acc, w) => {
      const s = (w.worker_status ?? w.status ?? '').toUpperCase();
      acc.total++;
      if (s === 'AVAILABLE')    acc.available++;
      else if (s === 'BUSY')    acc.busy++;
      else                       acc.unavailable++;
      return acc;
    },
    { total: 0, available: 0, busy: 0, unavailable: 0 }
  );

  return (
    <div className="flex flex-col gap-6 p-6">
      <h2 className="text-lg font-semibold text-slate-100">Workers</h2>

      {/* Summary cards */}
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
        <MetricCard title="Total"       value={counts.total}       icon={<Users size={18}/>}     accent="slate"  />
        <MetricCard title="Available"   value={counts.available}   icon={<UserCheck size={18}/>}  accent="green"  />
        <MetricCard title="Busy"        value={counts.busy}        icon={<UserCog size={18}/>}    accent="blue"   />
        <MetricCard title="Unavailable" value={counts.unavailable} icon={<UserX size={18}/>}      accent="orange" />
      </div>

      {/* Table */}
      <div className="rounded-xl border border-slate-800 bg-slate-900 overflow-hidden">
        {loading && workers.length === 0 ? (
          <p className="p-6 text-sm text-slate-400 animate-pulse">Loading workers…</p>
        ) : workers.length === 0 ? (
          <p className="p-6 text-sm text-slate-500">No workers registered.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b border-slate-800 bg-slate-950/50">
                  {['Worker ID', 'Name', 'Status', 'Last Heartbeat', 'Active Jobs', 'Capacity'].map((h) => (
                    <th key={h} className="px-4 py-3 text-left text-xs font-semibold uppercase tracking-wider text-slate-500">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {workers.map((w: any, i: number) => {
                  const hb = relativeTime(w.last_heartbeat_at ?? w.last_heartbeat ?? w.lastHeartbeat);
                  const status = (w.worker_status ?? w.status ?? '').toUpperCase();
                  return (
                    <tr key={w.worker_id ?? w.id ?? i} className="border-b border-slate-800/50 hover:bg-slate-800/30 transition-colors">
                      <td className="px-4 py-3 font-mono text-xs text-slate-300">
                        {String(w.worker_id ?? w.id ?? '').slice(0, 12)}…
                      </td>
                      <td className="px-4 py-3 text-slate-300">{w.worker_name ?? w.name ?? '—'}</td>
                      <td className="px-4 py-3">
                        <div className="flex items-center gap-2">
                          <span className={clsx('h-2 w-2 rounded-full flex-shrink-0', DOT_COLOR[status] ?? 'bg-slate-400')} />
                          <StatusBadge status={status || 'UNKNOWN'} />
                        </div>
                      </td>
                      <td className={clsx('px-4 py-3 text-xs', hb.stale ? 'text-red-400' : 'text-slate-400')}>
                        {hb.label}
                      </td>
                      <td className="px-4 py-3 text-slate-300">
                        {w.current_active_assignments ?? w.active_jobs ?? w.activeJobs ?? 0}
                      </td>
                      <td className="px-4 py-3 text-slate-300">
                        {w.concurrency_limit ?? w.concurrency ?? w.capacity ?? '—'}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
