import React from 'react';
import clsx from 'clsx';

type MetricCardProps = {
  title: string;
  value: string | number;
  subtitle?: string;
  icon?: any;
  accent?: 'blue' | 'green' | 'yellow' | 'red' | 'orange' | 'slate' | 'purple';
  color?: 'blue' | 'green' | 'yellow' | 'red' | 'orange' | 'slate' | 'purple';
  className?: string;
};

const ACCENT_ICON_BG: Record<string, string> = {
  blue:   'bg-blue-500/20 text-blue-400',
  green:  'bg-green-500/20 text-green-400',
  yellow: 'bg-yellow-500/20 text-yellow-400',
  red:    'bg-red-500/20 text-red-400',
  orange: 'bg-orange-500/20 text-orange-400',
  slate:  'bg-slate-500/20 text-slate-400',
  purple: 'bg-purple-500/20 text-purple-400',
};

const ACCENT_VALUE: Record<string, string> = {
  blue:   'text-blue-300',
  green:  'text-green-300',
  yellow: 'text-yellow-300',
  red:    'text-red-300',
  orange: 'text-orange-300',
  slate:  'text-slate-300',
  purple: 'text-purple-300',
};

export function MetricCard({
  title,
  value,
  subtitle,
  icon,
  accent,
  color,
  className,
}: MetricCardProps) {
  const chosenAccent = (color || accent || 'slate') as keyof typeof ACCENT_ICON_BG;

  const renderIcon = () => {
    if (!icon) return null;
    if (React.isValidElement(icon)) return icon;
    if (typeof icon === 'function') {
      const IconComponent = icon as React.ComponentType<{ size?: number }>;
      return <IconComponent size={18} />;
    }
    return null;
  };

  return (
    <div
      className={clsx(
        'flex items-center gap-4 rounded-xl border border-slate-800 bg-slate-900 px-5 py-4',
        className
      )}
    >
      {icon && (
        <div className={clsx('flex h-10 w-10 items-center justify-center rounded-lg', ACCENT_ICON_BG[chosenAccent] || ACCENT_ICON_BG.slate)}>
          {renderIcon()}
        </div>
      )}
      <div className="min-w-0 flex-1">
        <p className="text-xs font-medium uppercase tracking-wider text-slate-400">{title}</p>
        <p className={clsx('mt-0.5 text-2xl font-bold font-mono', ACCENT_VALUE[chosenAccent] || ACCENT_VALUE.slate)}>{value ?? '—'}</p>
        {subtitle && <p className="mt-0.5 text-xs text-slate-500">{subtitle}</p>}
      </div>
    </div>
  );
}
