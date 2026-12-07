import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'

export type RiskLevel = 'high' | 'medium' | 'low'

export function getRiskLevel(score: number): RiskLevel {
  if (score >= 0.8) return 'high'
  if (score >= 0.6) return 'medium'
  return 'low'
}

const LABELS: Record<RiskLevel, string> = {
  high: 'Cao',
  medium: 'Trung bình',
  low: 'Thấp',
}

export function RiskScoreBadge({
  score,
  className,
}: {
  score: number
  className?: string
}) {
  const level = getRiskLevel(score)

  return (
    <Badge
      variant={level === 'low' ? 'secondary' : 'outline'}
      className={cn(
        level === 'high' && 'border-destructive/30 bg-destructive/10 text-destructive',
        level === 'medium' && 'border-warning/30 bg-warning/10 text-warning',
        className,
      )}
    >
      {LABELS[level]}
    </Badge>
  )
}
