import { cn } from '@/lib/utils'

interface ShortcutBadgeProps {
  keys: string[]
  className?: string
}

export function ShortcutBadge({ keys, className }: ShortcutBadgeProps) {
  return (
    <span className={cn('ml-1 inline-flex items-center gap-0.5 text-[var(--bt-font-xs)] text-muted-foreground', className)}>
      {keys.map((key, idx) => (
        <span key={idx} className="inline-flex items-center justify-center h-3 px-1 rounded bg-muted border border-border text-[var(--bt-font-xs)]">
          {key}
        </span>
      ))}
    </span>
  )
}