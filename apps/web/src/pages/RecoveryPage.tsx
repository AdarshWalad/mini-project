import { useMemo, useState } from 'react';
import { RefreshCw, AlertTriangle, CheckCircle2, ShieldAlert, Clock, Filter } from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';
import { MetricCard } from '../components/MetricCard';

function OutcomeBadge({ outcome }: { outcome: string }) {
  const styles: Record<string, string> = {
    REQUEUED: 'bg-yellow-500/10 text-yellow-400 border-yellow-500/20',
    TERMINAL_FAILURE: 'bg-red-500/10 text-red-400 border-red-500/20',
    ALREADY_COMPLETED: 'bg-green-500/10 text-green-400 border-green-500/20',
    DUPLICATE_EVENT: 'bg-slate-500/10 text-slate-400 border-slate-500/20',
    RECOVERY_ERROR: 'bg-orange-500/10 text-orange-400 border-orange-500/20',
    SKIPPED_INELIGIBLE: 'bg-purple-500/10 text-purple-400 border-purple-500/20',
  };

  const current = styles[outcome] || 'bg-slate-500/10 text-slate-400 border-slate-500/20';

  return (
    <span className={`inline-flex items-center px-2 py-0.5 rounded text-xs font-medium border ${current}`}>
      {outcome}
    </span>
  );
}

export function RecoveryPage() {
  const { data: recoveryData, loading: recLoading } = usePolling(
    useMemo(() => api.getDashboardRecovery, []),
    2500
  );

  const [filterOutcome, setFilterOutcome] = useState<string>('ALL');
  const [searchTerm, setSearchTerm] = useState('');

  const stats = (recoveryData as any)?.stats ?? {};
  const history: any[] = (recoveryData as any)?.recent ?? [];

  const filteredHistory = history.filter((item) => {
    const matchesFilter = filterOutcome === 'ALL' || item.outcome === filterOutcome;
    const matchesSearch =
      !searchTerm ||
      item.task_id?.toLowerCase().includes(searchTerm.toLowerCase()) ||
      item.failure_code?.toLowerCase().includes(searchTerm.toLowerCase()) ||
      item.reason?.toLowerCase().includes(searchTerm.toLowerCase());
    return matchesFilter && matchesSearch;
  });

  return (
    <div className="space-y-6">
      {/* Header */}
      <div>
        <h1 className="text-2xl font-bold tracking-tight text-white flex items-center gap-2">
          <RefreshCw className="text-yellow-400" size={24} />
          E3 — Failure Recovery Engine
        </h1>
        <p className="text-sm text-slate-400 mt-1">
          Durable retry evaluation, bounded exponential backoff calculation, and downstream re-queue coordination.
        </p>
      </div>

      {/* Metric Cards */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <MetricCard
          title="Total Recoveries"
          value={stats.total_recoveries ?? 0}
          icon={RefreshCw}
          color="yellow"
        />
        <MetricCard
          title="Retries Scheduled"
          value={stats.total_retries ?? 0}
          icon={Clock}
          color="blue"
        />
        <MetricCard
          title="Terminal Failures"
          value={stats.terminal_failures ?? 0}
          icon={ShieldAlert}
          color="red"
        />
        <MetricCard
          title="Pending / Processing"
          value={stats.pending ?? 0}
          icon={AlertTriangle}
          color="orange"
        />
      </div>

      {/* Filter and Search Bar */}
      <div className="flex flex-col sm:flex-row items-center justify-between gap-4 bg-slate-900 border border-slate-800 p-4 rounded-xl">
        <div className="flex items-center gap-2 w-full sm:w-auto">
          <Filter size={16} className="text-slate-400" />
          <span className="text-xs font-semibold text-slate-400 uppercase tracking-wider">Outcome:</span>
          <div className="flex flex-wrap gap-1">
            {['ALL', 'REQUEUED', 'TERMINAL_FAILURE', 'ALREADY_COMPLETED', 'DUPLICATE_EVENT'].map((o) => (
              <button
                key={o}
                onClick={() => setFilterOutcome(o)}
                className={`px-2.5 py-1 text-xs rounded-lg font-medium transition-colors ${
                  filterOutcome === o
                    ? 'bg-yellow-500/20 text-yellow-300 border border-yellow-500/30'
                    : 'bg-slate-800 text-slate-400 hover:text-slate-200'
                }`}
              >
                {o}
              </button>
            ))}
          </div>
        </div>

        <div className="w-full sm:w-72">
          <input
            type="text"
            placeholder="Search task ID or error..."
            value={searchTerm}
            onChange={(e) => setSearchTerm(e.target.value)}
            className="w-full bg-slate-950 border border-slate-800 rounded-lg px-3 py-1.5 text-sm text-slate-200 placeholder-slate-500 focus:outline-none focus:border-blue-500"
          />
        </div>
      </div>

      {/* Recovery Records Table */}
      <div className="bg-slate-900 border border-slate-800 rounded-xl overflow-hidden shadow-lg">
        <div className="px-5 py-4 border-b border-slate-800 flex items-center justify-between">
          <h2 className="text-base font-semibold text-slate-100">Recovery Audit Records</h2>
          <span className="text-xs text-slate-400">{filteredHistory.length} records</span>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm text-slate-300">
            <thead className="bg-slate-950/70 text-xs font-semibold uppercase text-slate-400 border-b border-slate-800">
              <tr>
                <th className="px-4 py-3">Task ID</th>
                <th className="px-4 py-3">Attempt Progression</th>
                <th className="px-4 py-3">Failure Diagnostic</th>
                <th className="px-4 py-3">Backoff Delay</th>
                <th className="px-4 py-3">Outcome</th>
                <th className="px-4 py-3">State</th>
                <th className="px-4 py-3">Timestamp</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60 font-mono text-xs">
              {filteredHistory.length === 0 ? (
                <tr>
                  <td colSpan={7} className="px-4 py-8 text-center text-slate-500 font-sans">
                    {recLoading ? 'Loading recovery records...' : 'No recovery events found matching the criteria.'}
                  </td>
                </tr>
              ) : (
                filteredHistory.map((rec) => (
                  <tr key={rec.recovery_id} className="hover:bg-slate-800/40 transition-colors">
                    <td className="px-4 py-3 font-semibold text-slate-200">
                      {rec.task_id}
                    </td>
                    <td className="px-4 py-3">
                      <span className="text-red-400">Attempt {rec.failed_attempt}</span>
                      {rec.next_attempt ? (
                        <>
                          <span className="text-slate-500 mx-1.5">→</span>
                          <span className="text-green-400 font-semibold">Attempt {rec.next_attempt}</span>
                        </>
                      ) : (
                        <span className="text-slate-500 ml-1.5">(Exhausted)</span>
                      )}
                    </td>
                    <td className="px-4 py-3 max-w-xs truncate">
                      <span className="text-yellow-400 font-medium">[{rec.failure_code || 'ERROR'}]</span>{' '}
                      <span className="text-slate-400">{rec.reason || rec.failure_message || 'N/A'}</span>
                    </td>
                    <td className="px-4 py-3 text-slate-300">
                      {rec.delay_ms != null ? `${rec.delay_ms} ms` : '-'}
                    </td>
                    <td className="px-4 py-3">
                      <OutcomeBadge outcome={rec.outcome || 'PENDING'} />
                    </td>
                    <td className="px-4 py-3">
                      <span
                        className={`px-1.5 py-0.5 rounded text-[11px] ${
                          rec.state === 'COMMITTED'
                            ? 'text-green-400 bg-green-500/10'
                            : rec.state === 'PROCESSING'
                            ? 'text-blue-400 bg-blue-500/10'
                            : 'text-yellow-400 bg-yellow-500/10'
                        }`}
                      >
                        {rec.state}
                      </span>
                    </td>
                    <td className="px-4 py-3 text-slate-400">
                      {new Date(rec.created_at).toLocaleTimeString()}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
