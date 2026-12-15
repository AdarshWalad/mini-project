import { BrowserRouter, Routes, Route } from 'react-router-dom';
import { Sidebar } from './components/Sidebar';
import { OverviewPage } from './pages/OverviewPage';
import { QueuePage } from './pages/QueuePage';
import { WorkersPage } from './pages/WorkersPage';
import { TasksPage } from './pages/TasksPage';
import { RecoveryPage } from './pages/RecoveryPage';
import { EventsPage } from './pages/EventsPage';
import { DemoPage } from './pages/DemoPage';
import { Activity, Cpu } from 'lucide-react';

export default function App() {
  return (
    <BrowserRouter>
      <div className="flex h-screen w-screen overflow-hidden bg-slate-950 font-sans text-slate-100">
        {/* Left Sidebar */}
        <Sidebar />

        {/* Main Content Area */}
        <div className="flex flex-1 flex-col overflow-hidden">
          {/* Top Header */}
          <header className="flex h-16 shrink-0 items-center justify-between border-b border-slate-800 bg-slate-900/80 px-6 backdrop-blur">
            <div className="flex items-center gap-3">
              <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-blue-600/20 text-blue-400 border border-blue-500/30">
                <Cpu size={20} />
              </div>
              <div>
                <h1 className="text-base font-bold text-white tracking-tight">
                  Distributed Job Queue & Task Processing System
                </h1>
                <p className="text-xs text-slate-400">
                  KLE Technological University — Team 11 Mini Project (E1, E2, E3, E4)
                </p>
              </div>
            </div>

            {/* Status Indicator */}
            <div className="flex items-center gap-4">
              <div className="flex items-center gap-2 rounded-full bg-slate-950/80 border border-slate-800 px-3 py-1 text-xs">
                <span className="h-2 w-2 rounded-full bg-green-500 animate-pulse"></span>
                <span className="font-mono text-slate-300">Cluster Online</span>
              </div>
              <span className="text-xs font-mono text-slate-500 border-l border-slate-800 pl-4">
                v1.0.0 (Node/PostgreSQL)
              </span>
            </div>
          </header>

          {/* Page Body */}
          <main className="flex-1 overflow-y-auto p-6">
            <div className="mx-auto max-w-7xl">
              <Routes>
                <Route path="/" element={<OverviewPage />} />
                <Route path="/queue" element={<QueuePage />} />
                <Route path="/workers" element={<WorkersPage />} />
                <Route path="/tasks" element={<TasksPage />} />
                <Route path="/recovery" element={<RecoveryPage />} />
                <Route path="/events" element={<EventsPage />} />
                <Route path="/demo" element={<DemoPage />} />
              </Routes>
            </div>
          </main>
        </div>
      </div>
    </BrowserRouter>
  );
}
