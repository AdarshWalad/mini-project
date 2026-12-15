import clsx from 'clsx';

type StatusBadgeProps = {
  status: string;
  className?: string;
};

const STATUS_STYLES: Record<string, string> = {
  // Task statuses
  WAITING:    'bg-yellow-500/20 text-yellow-300 border-yellow-500/30',
  RUNNING:    'bg-blue-500/20 text-blue-300 border-blue-500/30',
  COMPLETED:  'bg-green-500/20 text-green-300 border-green-500/30',
  FAILED:     'bg-red-500/20 text-red-300 border-red-500/30',
  PENDING:    'bg-yellow-500/20 text-yellow-300 border-yellow-500/30',

  // Worker statuses
  AVAILABLE:    'bg-green-500/20 text-green-300 border-green-500/30',
  BUSY:         'bg-blue-500/20 text-blue-300 border-blue-500/30',
  UNAVAILABLE:  'bg-orange-500/20 text-orange-300 border-orange-500/30',
  DISCONNECTED: 'bg-red-500/20 text-red-300 border-red-500/30',

  // Assignment statuses
  ASSIGNED:   'bg-indigo-500/20 text-indigo-300 border-indigo-500/30',
  DISPATCHED: 'bg-purple-500/20 text-purple-300 border-purple-500/30',
  SUCCESS:    'bg-green-500/20 text-green-300 border-green-500/30',
  TIMEOUT:    'bg-orange-500/20 text-orange-300 border-orange-500/30',

  // Recovery outcomes
  REQUEUED:            'bg-yellow-500/20 text-yellow-300 border-yellow-500/30',
  TERMINAL_FAILURE:    'bg-red-500/20 text-red-300 border-red-500/30',
  ALREADY_COMPLETED:   'bg-green-500/20 text-green-300 border-green-500/30',
  DUPLICATE_EVENT:     'bg-slate-500/20 text-slate-300 border-slate-500/30',
};

export function StatusBadge({ status, className }: StatusBadgeProps) {
  const style = STATUS_STYLES[status?.toUpperCase?.()] ?? 'bg-slate-500/20 text-slate-300 border-slate-500/30';
  return (
    <span
      className={clsx(
        'inline-flex items-center px-2 py-0.5 rounded text-xs font-medium border',
        style,
        className
      )}
    >
      {status}
    </span>
  );
}
