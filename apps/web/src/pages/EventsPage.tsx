import { useMemo, useState } from 'react';
import { Activity, CheckCircle, XCircle, ArrowRight, UserPlus, AlertOctagon, RotateCcw, Filter, Radio } from 'lucide-react';
import { usePolling } from '../hooks/usePolling';
import { api } from '../services/api';

function getEventIcon(eventType: string) {
  if (eventType.includes('completed')) return <CheckCircle size={16} className="text-green-400" />;
  if (eventType.includes('failed') || eventType.includes('unavailable')) return <XCircle size={16} className="text-red-400" />;
  if (eventType.includes('registered')) return <UserPlus size={16} className="text-blue-400" />;
  if (eventType.includes('requeue') || eventType.includes('recovery')) return <RotateCcw size={16} className="text-yellow-400" />;
  if (eventType.includes('started') || eventType.includes('dispatch')) return <ArrowRight size={16} className="text-purple-400" />;
  return <Radio size={16} className="text-slate-400" />;
}

export function EventsPage() {
  const { data: eventsData, loading, refresh } = usePolling(
    useMemo(() => api.getDashboardEvents, []),
    2000
  );

  const [filterType, setFilterType] = useState('ALL');
  const [search, setSearch] = useState('');

  const events: any[] = (eventsData as any)?.events ?? [];

  const filteredEvents = events.filter((ev) => {
    const matchesFilter = filterType === 'ALL' || ev.event_type.toLowerCase().includes(filterType.toLowerCase());
    const matchesSearch =
      !search ||
      ev.message?.toLowerCase().includes(search.toLowerCase()) ||
      ev.task_id?.toLowerCase().includes(search.toLowerCase()) ||
      ev.worker_id?.toLowerCase().includes(search.toLowerCase());
    return matchesFilter && matchesSearch;
  });

  return (
    <div className="space-y-6">
      {/* Header */}
      <div>
        <h1 className="text-2xl font-bold tracking-tight text-white flex items-center gap-2">
          <Activity className="text-blue-400" size={24} />
          Distributed System Event Stream
        </h1>
        <p className="text-sm text-slate-400 mt-1">
          Real-time transactional outbox and worker lifecycle events across all four engines.
        </p>
      </div>

      {/* Filter and Search Bar */}
      <div className="flex flex-col sm:flex-row items-center justify-between gap-4 bg-slate-900 border border-slate-800 p-4 rounded-xl">
        <div className="flex items-center gap-2 w-full sm:w-auto">
          <Filter size={16} className="text-slate-400" />
          <span className="text-xs font-semibold text-slate-400 uppercase tracking-wider">Type:</span>
          <div className="flex flex-wrap gap-1">
            {['ALL', 'TASK', 'WORKER', 'RECOVERY'].map((type) => (
              <button
                key={type}
                onClick={() => setFilterType(type)}
                className={`px-2.5 py-1 text-xs rounded-lg font-medium transition-colors ${
                  filterType === type
                    ? 'bg-blue-600/20 text-blue-300 border border-blue-600/30'
                    : 'bg-slate-800 text-slate-400 hover:text-slate-200'
                }`}
              >
                {type}
              </button>
            ))}
          </div>
        </div>

        <div className="w-full sm:w-72">
          <input
            type="text"
            placeholder="Search event messages, IDs..."
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className="w-full bg-slate-950 border border-slate-800 rounded-lg px-3 py-1.5 text-sm text-slate-200 placeholder-slate-500 focus:outline-none focus:border-blue-500"
          />
        </div>
      </div>

      {/* Events Timeline List */}
      <div className="bg-slate-900 border border-slate-800 rounded-xl overflow-hidden shadow-lg">
        <div className="px-5 py-4 border-b border-slate-800 flex items-center justify-between">
          <h2 className="text-base font-semibold text-slate-100">Live System Log ({filteredEvents.length})</h2>
          <div className="flex items-center gap-2">
            <span className="inline-block w-2 h-2 rounded-full bg-green-500 animate-pulse"></span>
            <span className="text-xs text-slate-400">Stream Connected</span>
          </div>
        </div>

        <div className="divide-y divide-slate-800/60 max-h-[650px] overflow-y-auto">
          {filteredEvents.length === 0 ? (
            <div className="px-5 py-12 text-center text-slate-500">
              {loading ? 'Streaming events...' : 'No system events recorded yet.'}
            </div>
          ) : (
            filteredEvents.map((ev) => (
              <div key={ev.id} className="p-4 hover:bg-slate-800/40 transition-colors flex items-start gap-3.5">
                <div className="mt-0.5 p-2 rounded-lg bg-slate-950 border border-slate-800 shrink-0">
                  {getEventIcon(ev.event_type)}
                </div>
                <div className="flex-1 min-w-0">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-mono font-semibold text-blue-400">
                      {ev.event_type}
                    </span>
                    <span className="text-xs text-slate-500 font-mono">
                      {new Date(ev.timestamp).toLocaleTimeString()}
                    </span>
                  </div>
                  <p className="text-sm text-slate-200 mt-1 font-sans font-medium">
                    {ev.message}
                  </p>
                  {(ev.task_id || ev.worker_id) && (
                    <div className="flex items-center gap-2 mt-1.5 font-mono text-xs text-slate-400">
                      {ev.task_id && (
                        <span className="bg-slate-950 px-2 py-0.5 rounded border border-slate-800">
                          task: {ev.task_id}
                        </span>
                      )}
                      {ev.worker_id && (
                        <span className="bg-slate-950 px-2 py-0.5 rounded border border-slate-800">
                          worker: {ev.worker_id}
                        </span>
                      )}
                    </div>
                  )}
                </div>
              </div>
            ))
          )}
        </div>
      </div>
    </div>
  );
}
