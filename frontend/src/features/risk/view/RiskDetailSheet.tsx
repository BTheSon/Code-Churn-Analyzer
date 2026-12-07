import { InfoIcon } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Separator } from '@/components/ui/separator'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { formatDecimal, formatInteger, formatPercent, formatScore } from '@/shared/lib/format'
import { formatWeek } from '@/shared/lib/weeks'
import type { RankedFileRisk } from '@/features/dashboard/model/selectors'
import { RiskScoreBadge } from './RiskScoreBadge'

function Metric({
  label,
  value,
  hint,
}: {
  label: string
  value: string
  hint?: string
}) {
  return (
    <div className="flex flex-col gap-1 rounded-lg border bg-muted/30 p-3">
      <span className="text-xs text-muted-foreground">{label}</span>
      <span className="font-mono text-sm font-medium tabular-nums">{value}</span>
      {hint ? <span className="text-[11px] text-muted-foreground">{hint}</span> : null}
    </div>
  )
}

export function RiskDetailSheet({
  row,
  open,
  onOpenChange,
}: {
  row: RankedFileRisk | null
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-lg">
        <SheetHeader>
          <SheetTitle>Chi tiết tệp</SheetTitle>
          <SheetDescription>
            {row ? `Tuần ${formatWeek(row.weekStart)}` : 'Chọn một tệp để xem chi tiết.'}
          </SheetDescription>
        </SheetHeader>

        {row ? (
          <div className="flex flex-col gap-4 px-4 pb-6">
            <div className="flex flex-col gap-2 rounded-lg border bg-muted/30 p-3">
              <span className="text-xs text-muted-foreground">Đường dẫn</span>
              <code className="text-xs break-all">{row.filePath}</code>
              <div className="flex flex-wrap items-center gap-2 pt-1">
                <RiskScoreBadge score={row.riskScore} />
                <Badge variant="outline">Hạng {row.rank}</Badge>
              </div>
            </div>

            <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
              <Metric
                label="Điểm rủi ro (0–1)"
                value={formatScore(row.riskScore)}
                hint="Điểm xếp hạng, không phải xác suất đã hiệu chuẩn"
              />
              <Metric
                label="Churn tương đối"
                value={formatPercent(row.churnRel)}
                hint="NULL khi LOC sau tuần = 0/NULL/âm"
              />
              <Metric
                label="Churn tuyệt đối"
                value={formatInteger(row.churnAbs)}
                hint="Tổng dòng thêm + xóa trong tuần"
              />
              <Metric
                label="Số lần sửa"
                value={formatInteger(row.churnCount)}
                hint="Số commit chạm tệp trong tuần"
              />
              <Metric
                label="Số tác giả"
                value={formatInteger(row.nAuthors)}
                hint="Đếm theo author_email (không hiển thị email)"
              />
              <Metric
                label="Đóng góp entropy"
                value={formatDecimal(row.entropyContrib, 4)}
                hint="Thành phần −p·log2(p), không phải phần trăm"
              />
            </div>

            <Separator />

            <div className="flex flex-col gap-1 text-xs text-muted-foreground">
              <p>
                Mô hình:{' '}
                <span className="font-mono text-foreground">
                  {row.modelVersion || '—'}
                </span>
              </p>
              <p className="flex items-start gap-1.5">
                <InfoIcon className="mt-0.5 size-3.5 shrink-0" aria-hidden="true" />
                Điểm rủi ro nằm trong miền 0–1; giá trị NULL không được thay bằng 0.
              </p>
            </div>
          </div>
        ) : null}
      </SheetContent>
    </Sheet>
  )
}
