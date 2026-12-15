import { NavLink } from 'react-router-dom';
import {
  Home,
  Layers,
  Users,
  List,
  RefreshCw,
  Activity,
  Play,
} from 'lucide-react';
import clsx from 'clsx';

const NAV_ITEMS = [
  { to: '/',         label: 'Overview',      icon: Home },
  { to: '/queue',    label: 'Queue',         icon: Layers },
  { to: '/workers',  label: 'Workers',       icon: Users },
  { to: '/tasks',    label: 'Tasks',         icon: List },
  { to: '/recovery', label: 'Recovery',      icon: RefreshCw },
  { to: '/events',   label: 'Events',        icon: Activity },
  { to: '/demo',     label: 'Demo Controls', icon: Play },
];

export function Sidebar() {
  return (
    <aside className="flex h-full w-56 flex-col border-r border-slate-800 bg-slate-900">
      <div className="flex flex-col gap-1 p-3 pt-4">
        {NAV_ITEMS.map(({ to, label, icon: Icon }) => (
          <NavLink
            key={to}
            to={to}
            end={to === '/'}
            className={({ isActive }) =>
              clsx(
                'flex items-center gap-3 rounded-lg px-3 py-2.5 text-sm font-medium transition-colors',
                isActive
                  ? 'bg-blue-600/20 text-blue-300 border border-blue-600/30'
                  : 'text-slate-400 hover:bg-slate-800 hover:text-slate-200'
              )
            }
          >
            <Icon size={16} />
            {label}
          </NavLink>
        ))}
      </div>
    </aside>
  );
}
