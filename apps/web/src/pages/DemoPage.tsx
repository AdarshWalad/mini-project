import { useState } from 'react';
import {
  Play,
  PlusCircle,
  RefreshCw,
  AlertTriangle,
  UserCheck,
  UserX,
  Zap,
  Terminal,
  Activity,
  Layers,
  CheckCircle,
} from 'lucide-react';
import { api } from '../services/api';

export function DemoPage() {
  const [logs, setLogs] = useState<Array<{ id: string; time: string; text: string; type: 'info' | 'success' | 'warn' | 'error' }>>([
    {
      id: 'init',
      time: new Date().toLocaleTimeString(),
      text: 'Demo Control Center Ready. Use controls below to invoke real engine actions.',
      type: 'info',
    },
  ]);
  const [loading, setLoading] = useState<string | null>(null);

  // Form states
  const [workerId, setWorkerId] = useState('worker-001');
  const [workerName, setWorkerName] = useState('Alpha Worker');
  const [concurrency, setConcurrency] = useState(3);
  const [targetWorkerId, setTargetWorkerId] = useState('worker-001');

  const addLog = (text: string, type: 'info' | 'success' | 'warn' | 'error' = 'info') => {
    setLogs((prev) => [
      {
        id: Math.random().toString(),
        time: new Date().toLocaleTimeString(),
        text,
        type,
      },
      ...prev.slice(0, 50),
    ]);
  };

  const runAction = async (name: string, fn: () => Promise<any>) => {
    setLoading(name);
    addLog(`[ACTION] Executing: ${name}...`, 'info');
    try {
      const res = await fn();
      addLog(`[SUCCESS] ${name} completed: ${JSON.stringify(res)}`, 'success');
    } catch (err: any) {
      addLog(`[ERROR] ${name} failed: ${err.message}`, 'error');
    } finally {
      setLoading(null);
    }
  };

  return (
    <div className="space-y-6">
      {/* Header */}
      <div>
        <h1 className="text-2xl font-bold tracking-tight text-white flex items-center gap-2">
          <Play className="text-green-400" size={24} />
          Demo & Fault Simulation Control Panel
        </h1>
        <p className="text-sm text-slate-400 mt-1">
          Direct interactive triggers to exercise all 4 engines: submission, worker registration, heartbeat loss, and failure recovery.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        {/* Controls Column */}
        <div className="lg:col-span-2 space-y-6">
          {/* Quick Scenario Triggers */}
          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg">
            <h2 className="text-base font-semibold text-white flex items-center gap-2 mb-3">
              <Zap size={18} className="text-yellow-400" />
              Pre-built Demonstration Scenarios
            </h2>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              <button
                disabled={!!loading}
                onClick={() =>
                  runAction('Scenario 1: Happy Path Addition', () =>
                    api.submitTask('ADDITION')
                  )
                }
                className="flex items-center gap-2 p-3 text-left rounded-lg bg-slate-950 border border-slate-800 hover:border-blue-500/50 hover:bg-blue-950/20 text-slate-200 transition-all text-sm font-medium"
              >
                <CheckCircle size={16} className="text-green-400 shrink-0" />
                <div>
                  <div className="font-semibold text-white">Scenario 1: Success Flow</div>
                  <div className="text-xs text-slate-400">ADDITION task claimed and completed</div>
                </div>
              </button>

              <button
                disabled={!!loading}
                onClick={() =>
                  runAction('Scenario 2: Retry & Recovery', () =>
                    api.submitTask('FAIL_ONCE')
                  )
                }
                className="flex items-center gap-2 p-3 text-left rounded-lg bg-slate-950 border border-slate-800 hover:border-yellow-500/50 hover:bg-yellow-950/20 text-slate-200 transition-all text-sm font-medium"
              >
                <RefreshCw size={16} className="text-yellow-400 shrink-0" />
                <div>
                  <div className="font-semibold text-white">Scenario 2: Fail Once & Retry</div>
                  <div className="text-xs text-slate-400">Attempt 1 fails, E3 backoff, Attempt 2 succeeds</div>
                </div>
              </button>

              <button
                disabled={!!loading}
                onClick={() =>
                  runAction('Scenario 3: Heartbeat Timeout', () =>
                    api.simulateWorkerFailure(targetWorkerId)
                  )
                }
                className="flex items-center gap-2 p-3 text-left rounded-lg bg-slate-950 border border-slate-800 hover:border-orange-500/50 hover:bg-orange-950/20 text-slate-200 transition-all text-sm font-medium"
              >
                <AlertTriangle size={16} className="text-orange-400 shrink-0" />
                <div>
                  <div className="font-semibold text-white">Scenario 3: Worker Crash</div>
                  <div className="text-xs text-slate-400">E2 detects heartbeat loss, E3 requeues tasks</div>
                </div>
              </button>

              <button
                disabled={!!loading}
                onClick={() =>
                  runAction('Scenario 4: Retry Exhaustion', () =>
                    api.submitTask('ALWAYS_FAIL')
                  )
                }
                className="flex items-center gap-2 p-3 text-left rounded-lg bg-slate-950 border border-slate-800 hover:border-red-500/50 hover:bg-red-950/20 text-slate-200 transition-all text-sm font-medium"
              >
                <AlertTriangle size={16} className="text-red-400 shrink-0" />
                <div>
                  <div className="font-semibold text-white">Scenario 4: Retry Exhaustion</div>
                  <div className="text-xs text-slate-400">ALWAYS_FAIL reaches 3 attempts → FAILED</div>
                </div>
              </button>
            </div>
          </div>

          {/* Task Submission by Type */}
          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg">
            <h2 className="text-base font-semibold text-white flex items-center gap-2 mb-3">
              <Layers size={18} className="text-blue-400" />
              Submit Specific Task Type (E1 Interface)
            </h2>
            <div className="flex flex-wrap gap-2">
              {[
                { type: 'ADDITION', label: 'ADDITION (Sum)', color: 'blue' },
                { type: 'TEXT_PROCESSING', label: 'TEXT_PROCESSING (Uppercase)', color: 'purple' },
                { type: 'DATA_PROCESSING', label: 'DATA_PROCESSING (Stats)', color: 'emerald' },
                { type: 'FAIL_ONCE', label: 'FAIL_ONCE (Transient Error)', color: 'yellow' },
                { type: 'ALWAYS_FAIL', label: 'ALWAYS_FAIL (Exhaustion Demo)', color: 'red' },
              ].map(({ type, label }) => (
                <button
                  key={type}
                  disabled={!!loading}
                  onClick={() =>
                    runAction(`Submit ${type}`, () => api.submitTask(type))
                  }
                  className="px-3 py-2 rounded-lg bg-slate-950 border border-slate-800 hover:border-blue-500 text-xs font-semibold text-slate-200 hover:text-white transition-all"
                >
                  {label}
                </button>
              ))}
            </div>
          </div>

          {/* Worker Coordination Controls */}
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            {/* Register Worker Form */}
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg space-y-3">
              <h2 className="text-base font-semibold text-white flex items-center gap-2">
                <UserCheck size={18} className="text-emerald-400" />
                Register Worker (E2)
              </h2>
              <div className="space-y-2 text-xs">
                <div>
                  <label className="text-slate-400 block mb-1">Worker ID</label>
                  <input
                    type="text"
                    value={workerId}
                    onChange={(e) => setWorkerId(e.target.value)}
                    className="w-full bg-slate-950 border border-slate-800 rounded px-2.5 py-1.5 text-slate-200"
                  />
                </div>
                <div>
                  <label className="text-slate-400 block mb-1">Worker Name</label>
                  <input
                    type="text"
                    value={workerName}
                    onChange={(e) => setWorkerName(e.target.value)}
                    className="w-full bg-slate-950 border border-slate-800 rounded px-2.5 py-1.5 text-slate-200"
                  />
                </div>
                <div>
                  <label className="text-slate-400 block mb-1">Concurrency Limit</label>
                  <input
                    type="number"
                    min={1}
                    max={10}
                    value={concurrency}
                    onChange={(e) => setConcurrency(parseInt(e.target.value) || 1)}
                    className="w-full bg-slate-950 border border-slate-800 rounded px-2.5 py-1.5 text-slate-200"
                  />
                </div>
                <button
                  disabled={!!loading}
                  onClick={() =>
                    runAction('Register Worker', () =>
                      api.registerWorker({
                        worker_id: workerId,
                        worker_name: workerName,
                        concurrency_limit: concurrency,
                      })
                    )
                  }
                  className="w-full mt-2 py-2 rounded-lg bg-emerald-600 hover:bg-emerald-500 font-semibold text-white text-xs transition-colors"
                >
                  Register Worker
                </button>
              </div>
            </div>

            {/* Worker Fault Controls */}
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg space-y-3">
              <h2 className="text-base font-semibold text-white flex items-center gap-2">
                <UserX size={18} className="text-red-400" />
                Worker Fault Controls
              </h2>
              <div className="space-y-3 text-xs">
                <div>
                  <label className="text-slate-400 block mb-1">Target Worker ID</label>
                  <input
                    type="text"
                    value={targetWorkerId}
                    onChange={(e) => setTargetWorkerId(e.target.value)}
                    className="w-full bg-slate-950 border border-slate-800 rounded px-2.5 py-1.5 text-slate-200"
                  />
                </div>
                <div className="space-y-2 pt-2">
                  <button
                    disabled={!!loading}
                    onClick={() =>
                      runAction(`Simulate Failure: ${targetWorkerId}`, () =>
                        api.simulateWorkerFailure(targetWorkerId)
                      )
                    }
                    className="w-full py-2 rounded-lg bg-orange-600 hover:bg-orange-500 font-semibold text-white text-xs transition-colors"
                  >
                    Simulate Heartbeat Timeout (E2 Unavailable)
                  </button>

                  <button
                    disabled={!!loading}
                    onClick={() =>
                      runAction(`Deregister Worker: ${targetWorkerId}`, () =>
                        api.deleteWorker(targetWorkerId)
                      )
                    }
                    className="w-full py-2 rounded-lg bg-red-600/80 hover:bg-red-500 font-semibold text-white text-xs transition-colors"
                  >
                    Graceful Disconnect Worker
                  </button>
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* Live Terminal Logs Column */}
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 shadow-lg flex flex-col h-[600px]">
          <div className="flex items-center justify-between pb-3 border-b border-slate-800 mb-3">
            <h2 className="text-sm font-semibold text-white flex items-center gap-2 font-mono">
              <Terminal size={16} className="text-green-400" />
              Interactive Action Log
            </h2>
            <button
              onClick={() => setLogs([])}
              className="text-xs text-slate-500 hover:text-slate-300 transition-colors"
            >
              Clear
            </button>
          </div>

          <div className="flex-1 overflow-y-auto space-y-2 font-mono text-xs pr-1">
            {logs.map((log) => (
              <div
                key={log.id}
                className={`p-2 rounded border leading-relaxed ${
                  log.type === 'success'
                    ? 'bg-green-950/20 border-green-900/40 text-green-300'
                    : log.type === 'error'
                    ? 'bg-red-950/20 border-red-900/40 text-red-300'
                    : log.type === 'warn'
                    ? 'bg-yellow-950/20 border-yellow-900/40 text-yellow-300'
                    : 'bg-slate-950 border-slate-800/80 text-slate-300'
                }`}
              >
                <div className="text-[10px] text-slate-500 mb-0.5">{log.time}</div>
                <div>{log.text}</div>
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
