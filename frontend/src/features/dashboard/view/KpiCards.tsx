import {
  ActivityIcon,
  GitCommitHorizontalIcon,
  ShieldAlertIcon,
  WavesIcon,
} from 'lucide-react'
import type { ComponentType } from 'react'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'
import { formatInteger, formatScore } from '@/shared/lib/format'
import { formatWeek } from '@/shared/lib/weeks'
import type { KpiSummary } from '../model/selectors'

function KpiCard({
  title,
  value,
  hint,
  icon: Icon,
}: {
  title: string
  value: string
  hint: string
  icon: ComponentType<{ className?: string }>
}) {
  return (
    <Card className="gap-0 py-0">
      <CardHeader className="flex flex-row items-center justify-between gap-2 px-4 pt-4 pb-2">
        <CardTitle className="text-xs font-medium tracking-wide text-muted-foreground uppercase">
          {title}
        </CardTitle>
        <Icon className="size-4 text-muted-foreground" aria-hidden="true" />
      </CardHeader>
      <CardContent className="flex flex-col gap-1 px-4 pb-4">
        <p className="font-heading text-2xl font-semibold tabular-nums">
          {value}
        </p>
        <CardDescription className="text-xs">{hint}</CardDescription>
      </CardContent>
    </Card>
  )
}

export function KpiCards({
  kpis,
  riskWeek,
  isLoading,
}: {
  kpis: KpiSummary
  riskWeek: string
  isLoading?: boolean
}) {
  if (isLoading) {
    return (
      <section
        aria-label="Chỉ số tổng quan"
        className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4"
      >
        {[0, 1, 2, 3].map((item) => (
          <Skeleton key={item} className="h-[110px] rounded-xl" />
        ))}
      </section>
    )
  }

  return (
    <section
      aria-label="Chỉ số tổng quan"
      className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4"
    >
      <KpiCard
        title="Tổng commit"
        value={
          kpis.commitWeeks > 0 ? formatInteger(kpis.totalCommits) : '—'
        }
        hint={
          kpis.commitWeeks > 0
            ? 'Trong khoảng tuần đã chọn'
            : 'Chưa có dữ liệu commit'
        }
        icon={GitCommitHorizontalIcon}
      />
      <KpiCard
        title="Tổng churn"
        value={kpis.churnWeeks > 0 ? formatInteger(kpis.totalChurn) : '—'}
        hint={
          kpis.churnWeeks > 0
            ? 'Dòng thêm + dòng xóa'
            : 'Chưa có dữ liệu churn'
        }
        icon={ActivityIcon}
      />
      <KpiCard
        title="Entropy trung bình"
        value={formatScore(kpis.averageEntropy)}
        hint={
          kpis.entropyWeeks > 0
            ? `Trung bình ${kpis.entropyWeeks} tuần có dữ liệu (0–1)`
            : 'Chưa có tuần nào có dữ liệu entropy'
        }
        icon={WavesIcon}
      />
      <KpiCard
        title="Tệp rủi ro cao"
        value={
          kpis.riskFiles > 0
            ? `${formatInteger(kpis.highRiskFiles)} tệp`
            : '—'
        }
        hint={
          kpis.riskFiles > 0
            ? `Điểm ≥ ${kpis.riskThreshold.toFixed(2)} · tuần ${formatWeek(riskWeek)} · top 100`
            : 'Chưa có dữ liệu rủi ro'
        }
        icon={ShieldAlertIcon}
      />
    </section>
  )
}
