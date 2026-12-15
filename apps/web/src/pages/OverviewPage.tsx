import { useMemo } from 'react';
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  Cell,
} from 'recharts';
import {
  CheckCircle,
  Clock,
  Zap,
  XCircle,
  Users,
  UserCheck,
  UserCog,
  UserX,
  Layers,
  Timer,
} from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';
import { MetricCard } from '../components/MetricCard';

const STATUS_COLORS: Record<string, string> = {
  WAITING: '#eab308',
  RUNNING: '#3b82f6',
  COMPLETED: '#22c55e',
  FAILED: '#ef4444',
};

export function OverviewPage() {
  const { data: summary, loading: sumLoading } = usePolling(
    useMemo(() => api.getDashboardSummary, []),
    2000
  );
  const { data: eventsData, loading: evLoading } = usePolling(
    useMemo(() => api.getDashboardEvents, []),
    2000
  );

  const tasks = (summary as any)?.tasks ?? {};
  const workers = (summary as any)?.workers ?? {};
  const queue = (summary as any)?.queue ?? {};
  const performance = (summary as any)?.performance ?? {};

  const chartData = [
    { name: 'Waiting',   value: tasks.waiting   ?? 0, color: STATUS_COLORS.WAITING },
    { name: 'Running',   value: tasks.running   ?? 0, color: STATUS_COLORS.RUNNING },
    { name: 'Completed', value: tasks.completed ?? 0, color: STATUS_COLORS.COMPLETED },
    { name: 'Failed',    value: tasks.failed    ?? 0, color: STATUS_COLORS.FAILED },
  ];

  const events: any[] = (eventsData as any)?.events ?? (Array.isArray(eventsData) ? eventsData : []);
  const recentEvents = events.slice(0, 10);

  if (sumLoading && evLoading) {
    return (
      <div className="flex h-full items-center justify-center">
        <p className="text-slate-400 animate-pulse">Loading dashboard…</p>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-6 p-6">
      <h2 className="text-lg font-semibold text-slate-100">System Overview</h2>

      {/* Task Metrics */}
      <div>
        <p className="mb-3 text-xs font-semibold uppercase tracking-widest text-slate-500">Tasks</p>
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
          <MetricCard title="Total Tasks"  value={tasks.total     ?? 0} icon={<Layers size={18}/>}      accent="slate"  />
          <MetricCard title="Waiting"      value={tasks.waiting   ?? 0} icon={<Clock size={18}/>}       accent="yellow" />
          <MetricCard title="Running"      value={tasks.running   ?? 0} icon={<Zap size={18}/>}         accent="blue"   />
          <MetricCard title="Completed"    value={tasks.completed ?? 0} icon={<CheckCircle size={18}/>} accent="green"  />
          <MetricCard title="Failed"       value={tasks.failed    ?? 0} icon={<XCircle size={18}/>}     accent="red"    />
        </div>
      </div>

      {/* Worker Metrics */}
      <div>
        <p className="mb-3 text-xs font-semibold uppercase tracking-widest text-slate-500">Workers</p>
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
          <MetricCard title="Total Workers" value={workers.total       ?? 0} icon={<Users size={18}/>}    accent="slate"  />
          <MetricCard title="Available"     value={workers.available   ?? 0} icon={<UserCheck size={18}/>} accent="green"  />
          <MetricCard title="Busy"          value={workers.busy        ?? 0} icon={<UserCog size={18}/>}   accent="blue"   />
          <MetricCard title="Unavailable"   value={workers.unavailable ?? 0} icon={<UserX size={18}/>}     accent="orange" />
        </div>
      </div>

      {/* Queue + Perf */}
      <div className="grid grid-cols-2 gap-3">
        <MetricCard
          title="Queue Depth"
          value={queue.depth ?? 0}
          icon={<Layers size={18}/>}
          accent="purple"
          subtitle="Tasks waiting to be dispatched"
        />
        <MetricCard
          title="Avg Execution Time"
          value={performance.avgExecutionTimeMs != null ? `${Math.round(performance.avgExecutionTimeMs)} ms` : '—'}
          icon={<Timer size={18}/>}
          accent="blue"
          subtitle="Average across completed tasks"
        />
      </div>

      {/* Chart + Events */}
      <div className="grid gap-4 lg:grid-cols-2">
        {/* Bar Chart */}
        <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <p className="mb-4 text-sm font-semibold text-slate-300">Task Status Distribution</p>
          <ResponsiveContainer width="100%" height={200}>
            <BarChart data={chartData} margin={{ top: 0, right: 8, bottom: 0, left: -10 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="name" tick={{ fill: '#94a3b8', fontSize: 12 }} axisLine={false} tickLine={false} />
              <YAxis tick={{ fill: '#94a3b8', fontSize: 12 }} axisLine={false} tickLine={false} />
              <Tooltip
                contentStyle={{ background: '#0f172a', border: '1px solid #334155', borderRadius: 8, color: '#e2e8f0' }}
                cursor={{ fill: 'rgba(255,255,255,0.03)' }}
              />
              <Bar dataKey="value" radius={[4, 4, 0, 0]}>
                {chartData.map((entry, i) => (
                  <Cell key={i} fill={entry.color} />
                ))}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        </div>

        {/* Recent Events */}
        <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <p className="mb-4 text-sm font-semibold text-slate-300">Recent Events</p>
          {recentEvents.length === 0 ? (
            <p className="text-sm text-slate-500">No events yet.</p>
          ) : (
            <ul className="flex flex-col gap-2 overflow-y-auto max-h-52">
              {recentEvents.map((ev: any, i: number) => (
                <li key={i} className="flex items-start gap-2 text-xs">
                  <span className="mt-0.5 h-1.5 w-1.5 flex-shrink-0 rounded-full bg-blue-400" />
                  <div className="min-w-0">
                    <span className="font-medium text-slate-300">{ev.event_type ?? ev.type ?? 'EVENT'}</span>
                    {ev.task_id && <span className="ml-1 text-slate-500">· {String(ev.task_id).slice(0, 8)}</span>}
                    <p className="text-slate-500 truncate">{ev.created_at ? new Date(ev.created_at).toLocaleTimeString() : ''}</p>
                  </div>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
}
