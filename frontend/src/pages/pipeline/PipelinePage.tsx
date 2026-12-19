import { CheckCircle2Icon, InfoIcon, RefreshCwIcon } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Separator } from '@/components/ui/separator'
import { Skeleton } from '@/components/ui/skeleton'
import { Spinner } from '@/components/ui/spinner'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { usePipelineViewModel } from '@/features/pipeline/model/usePipelineViewModel'
import { PipelineStatusBadge } from '@/features/pipeline/view/PipelineStatusBadge'
import { QueryError } from '@/shared/components/DataState'
import {
  formatDateTime,
  formatInteger,
  formatRelativeTime,
} from '@/shared/lib/format'
import type { PipelineDataStatus } from '@/domain/models'

const STATUS_DESCRIPTION: Record<PipelineDataStatus, string> = {
  healthy: 'Dữ liệu được cập nhật trong ngưỡng cho phép.',
  stale: 'Dữ liệu tồn tại nhưng lần cập nhật cuối đã vượt ngưỡng cảnh báo.',
  no_data: 'Các bảng phân tích hiện đang trống.',
  unknown: 'Có dữ liệu nhưng không xác định được thời điểm cập nhật.',
}

const RECORD_ROWS = [
  { key: 'fileChanges', label: 'file_changes', description: 'Bản ghi thay đổi cấp tệp' },
  { key: 'fileWeekMetrics', label: 'file_week_metrics', description: 'Churn/entropy theo tệp/tuần' },
  { key: 'fileWeekRisk', label: 'file_week_risk', description: 'Điểm rủi ro theo tệp/tuần' },
  { key: 'repoWeekEntropy', label: 'repo_week_entropy', description: 'Entropy theo repo/tuần' },
  { key: 'dailyActivity', label: 'daily_activity', description: 'Hoạt động theo ngày/tác giả' },
] as const

export function PipelinePage() {
  const vm = usePipelineViewModel()
  const health = vm.health

  if (vm.isLoading) {
    return (
      <div className="flex flex-col gap-4">
        <Skeleton className="h-7 w-64" />
        <div className="grid gap-3 lg:grid-cols-3">
          <Skeleton className="h-[180px] rounded-xl lg:col-span-2" />
          <Skeleton className="h-[180px] rounded-xl" />
        </div>
        <Skeleton className="h-[320px] rounded-xl" />
      </div>
    )
  }

  if (vm.isError) {
    const message =
      vm.error instanceof Error ? vm.error.message : 'Không kết nối được API.'
    return (
      <div className="flex flex-col gap-4">
        <div className="flex flex-col gap-1">
          <h2 className="font-heading text-lg font-semibold">Giám sát dữ liệu</h2>
          <p className="text-sm text-muted-foreground">
            Trạng thái pipeline và độ mới của dữ liệu phân tích.
          </p>
        </div>
        <QueryError
          title="Không đọc được trạng thái pipeline"
          message={message}
          onRetry={() => {
            void vm.refetch()
          }}
        />
      </div>
    )
  }

  if (!health) {
    return (
      <QueryError
        title="Không có dữ liệu trạng thái"
        message="API không trả về thông tin pipeline."
        onRetry={() => {
          void vm.refetch()
        }}
      />
    )
  }

  const pipeline = health.pipeline
  const status: PipelineDataStatus = pipeline?.status ?? 'unknown'

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-1 sm:flex-row sm:items-end sm:justify-between">
        <div className="flex flex-col gap-1">
          <h2 className="font-heading text-lg font-semibold">Giám sát dữ liệu</h2>
          <p className="text-sm text-muted-foreground">
            Trạng thái pipeline và độ mới của dữ liệu phân tích (chỉ đọc).
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            void vm.refetch()
          }}
          disabled={vm.isFetching}
        >
          {vm.isFetching ? (
            <Spinner data-icon="inline-start" />
          ) : (
            <RefreshCwIcon data-icon="inline-start" />
          )}
          Làm mới
        </Button>
      </div>

      <div className="grid gap-3 lg:grid-cols-3">
        <Card className="gap-0 py-0 lg:col-span-2">
          <CardHeader className="flex flex-row items-start justify-between gap-3 border-b px-4 py-3">
            <div className="flex flex-col gap-0.5">
              <CardTitle className="text-sm font-semibold">
                Trạng thái pipeline
              </CardTitle>
              <CardDescription className="text-xs">
                {STATUS_DESCRIPTION[status]}
              </CardDescription>
            </div>
            <PipelineStatusBadge status={status} />
          </CardHeader>
          <CardContent className="grid gap-3 px-4 py-4 sm:grid-cols-3">
            <div className="flex flex-col gap-1">
              <span className="text-xs text-muted-foreground">Cập nhật lần cuối</span>
              <span className="text-sm font-medium">
                {formatRelativeTime(pipeline?.lastUpdated)}
              </span>
              <span className="text-[11px] text-muted-foreground">
                {formatDateTime(pipeline?.lastUpdated)} (UTC)
              </span>
            </div>
            <div className="flex flex-col gap-1">
              <span className="text-xs text-muted-foreground">Ngưỡng cảnh báo</span>
              <span className="text-sm font-medium">
                {pipeline ? `${pipeline.staleAfterMinutes} phút` : '—'}
              </span>
              <span className="text-[11px] text-muted-foreground">
                Sau ngưỡng, dữ liệu được coi là cũ
              </span>
            </div>
            <div className="flex flex-col gap-1">
              <span className="text-xs text-muted-foreground">Kiểm tra lúc</span>
              <span className="text-sm font-medium">
                {formatRelativeTime(health.checkedAt)}
              </span>
              <span className="text-[11px] text-muted-foreground">
                {formatDateTime(health.checkedAt)} (UTC)
              </span>
            </div>
          </CardContent>
        </Card>

        <Card className="gap-0 py-0">
          <CardHeader className="border-b px-4 py-3">
            <CardTitle className="text-sm font-semibold">Kết nối API</CardTitle>
            <CardDescription className="text-xs">
              {health.service} · v{health.version}
            </CardDescription>
          </CardHeader>
          <CardContent className="flex flex-col gap-2 px-4 py-4">
            <div className="flex items-center gap-2">
              <Badge
                variant={health.status === 'ok' ? 'secondary' : 'destructive'}
                className="w-fit"
              >
                {health.status === 'ok' ? 'API hoạt động' : 'API suy giảm'}
              </Badge>
            </div>
            <Separator />
            {health.dependencies.length === 0 ? (
              <p className="text-xs text-muted-foreground">Không có dependency.</p>
            ) : (
              health.dependencies.map((dependency) => (
                <div key={dependency.name} className="flex flex-col gap-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-sm font-medium">{dependency.name}</span>
                    <Badge
                      variant={
                        dependency.status === 'ok' ? 'secondary' : 'destructive'
                      }
                    >
                      {dependency.status === 'ok' ? 'OK' : 'Lỗi'}
                    </Badge>
                  </div>
                  {dependency.detail ? (
                    <p className="text-xs break-words text-muted-foreground">
                      {dependency.detail}
                    </p>
                  ) : null}
                </div>
              ))
            )}
            <p className="mt-auto pt-2 text-[11px] text-muted-foreground">
              Tự động kiểm tra mỗi 60 giây · API chỉ đọc
            </p>
          </CardContent>
        </Card>
      </div>

      {status === 'stale' ? (
        <Alert>
          <InfoIcon aria-hidden="true" />
          <AlertTitle>Dữ liệu có thể chưa mới</AlertTitle>
          <AlertDescription>
            Lần cập nhật cuối đã vượt {pipeline?.staleAfterMinutes ?? 30} phút.
            Kiểm tra pipeline ingestion/processing trước khi kết luận về dữ liệu.
          </AlertDescription>
        </Alert>
      ) : null}

      <Card className="gap-0 py-0">
        <CardHeader className="flex flex-row items-center justify-between gap-2 border-b px-4 py-3">
          <div className="flex flex-col gap-0.5">
            <CardTitle className="text-sm font-semibold">
              Số bản ghi theo bảng
            </CardTitle>
            <CardDescription className="text-xs">
              Đọc từ ClickHouse qua endpoint /health
            </CardDescription>
          </div>
          <Badge variant="outline">
            Tổng {formatInteger(pipeline?.recordCounts.total ?? 0)}
          </Badge>
        </CardHeader>
        <CardContent className="px-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Bảng</TableHead>
                <TableHead>Vai trò</TableHead>
                <TableHead className="text-right">Số bản ghi</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {RECORD_ROWS.map((row) => (
                <TableRow key={row.key}>
                  <TableCell className="font-mono text-xs">{row.label}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">
                    {row.description}
                  </TableCell>
                  <TableCell className="text-right font-mono text-xs tabular-nums">
                    {formatInteger(pipeline?.recordCounts[row.key] ?? 0)}
                  </TableCell>
                </TableRow>
              ))}
              <TableRow>
                <TableCell className="font-medium">Tổng</TableCell>
                <TableCell className="text-xs text-muted-foreground">
                  Cộng 5 bảng phân tích
                </TableCell>
                <TableCell className="text-right font-mono text-xs font-medium tabular-nums">
                  {formatInteger(pipeline?.recordCounts.total ?? 0)}
                </TableCell>
              </TableRow>
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <p className="flex items-start gap-1.5 text-xs text-muted-foreground">
        <CheckCircle2Icon className="mt-0.5 size-3.5 shrink-0" aria-hidden="true" />
        API chỉ cung cấp thao tác đọc. Trạng thái được xác định từ dữ liệu thực tế
        trong ClickHouse, không phải giá trị mô phỏng.
      </p>
    </div>
  )
}
