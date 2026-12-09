import { Badge } from '@/components/ui/badge'
import { Spinner } from '@/components/ui/spinner'
import type { PipelineDataStatus } from '@/domain/models'
import { cn } from '@/lib/utils'

export type PipelineBadgeStatus = PipelineDataStatus | 'loading' | 'error'

const LABELS: Record<PipelineBadgeStatus, string> = {
  healthy: 'Ổn định',
  stale: 'Dữ liệu cũ',
  no_data: 'Chưa có dữ liệu',
  unknown: 'Không xác định',
  loading: 'Đang tải',
  error: 'Mất kết nối',
}

export function PipelineStatusBadge({
  status,
  className,
}: {
  status: PipelineBadgeStatus
  className?: string
}) {
  const tone =
    status === 'healthy'
      ? 'border-success/30 bg-success/10 text-success'
      : status === 'stale'
        ? 'border-warning/30 bg-warning/10 text-warning'
        : status === 'error'
          ? 'border-destructive/30 bg-destructive/10 text-destructive'
          : 'border-border bg-muted text-muted-foreground'

  return (
    <Badge variant="outline" className={cn('gap-1.5', tone, className)}>
      {status === 'loading' ? (
        <Spinner className="size-3" />
      ) : (
        <span className="size-1.5 rounded-full bg-current" aria-hidden="true" />
      )}
      {LABELS[status]}
    </Badge>
  )
}
