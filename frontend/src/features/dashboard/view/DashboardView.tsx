import { useState, type ReactNode } from 'react'
import { Spinner } from '@/components/ui/spinner'
import { Skeleton } from '@/components/ui/skeleton'
import { ChurnChart } from '@/features/churn/view/ChurnChart'
import { CommitActivityChart } from '@/features/commits/view/CommitActivityChart'
import { TopAuthorsChart } from '@/features/commits/view/TopAuthorsChart'
import { EntropyChart } from '@/features/entropy/view/EntropyChart'
import { RiskDetailSheet } from '@/features/risk/view/RiskDetailSheet'
import { RiskTable } from '@/features/risk/view/RiskTable'
import type { RankedFileRisk } from '../model/selectors'
import { ChartCard } from '@/shared/components/ChartCard'
import {
  ChartSkeleton,
  EmptyState,
  QueryError,
} from '@/shared/components/DataState'
import { formatWeekRange } from '@/shared/lib/weeks'
import type { DashboardViewModel } from '../model/useDashboardViewModel'
import { FilterBar } from './FilterBar'
import { KpiCards } from './KpiCards'

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message
  return 'Đã xảy ra lỗi không xác định khi tải dữ liệu.'
}

function ChartBody({
  isLoading,
  error,
  isEmpty,
  emptyTitle,
  emptyDescription,
  onRetry,
  children,
}: {
  isLoading: boolean
  error: unknown
  isEmpty: boolean
  emptyTitle: string
  emptyDescription: string
  onRetry: () => void
  children: ReactNode
}) {
  if (isLoading) return <ChartSkeleton />
  if (error) return <QueryError message={errorMessage(error)} onRetry={onRetry} />
  if (isEmpty) {
    return (
      <EmptyState
        title={emptyTitle}
        description={emptyDescription}
        className="min-h-[300px]"
      />
    )
  }
  return children
}

function DashboardSkeleton() {
  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-2">
        <Skeleton className="h-6 w-56" />
        <Skeleton className="h-4 w-80" />
      </div>
      <Skeleton className="h-[86px] w-full rounded-xl" />
      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        {[0, 1, 2, 3].map((item) => (
          <Skeleton key={item} className="h-[110px] rounded-xl" />
        ))}
      </div>
      <div className="grid gap-3 xl:grid-cols-2">
        {[0, 1, 2, 3].map((item) => (
          <Skeleton key={item} className="h-[360px] rounded-xl" />
        ))}
      </div>
      <Skeleton className="h-[420px] rounded-xl" />
    </div>
  )
}

export function DashboardView({ vm }: { vm: DashboardViewModel }) {
  const [selectedFile, setSelectedFile] = useState<RankedFileRisk | null>(null)

  if (!vm.filters) {
    if (vm.status === 'loading') return <DashboardSkeleton />
    if (vm.status === 'error') {
      return (
        <QueryError
          title="Không tải được danh sách repository"
          message={errorMessage(vm.error)}
          onRetry={() => {
            vm.actions.refresh()
          }}
        />
      )
    }
    return (
      <EmptyState
        title="Chưa có repository"
        description="Chưa có repository nào được cấu hình để phân tích."
      />
    )
  }

  const refresh = () => {
    vm.actions.refresh()
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-1 sm:flex-row sm:items-end sm:justify-between">
        <div className="flex flex-col gap-1">
          <h2 className="font-heading text-lg font-semibold">
            Tổng quan repository
          </h2>
          <p className="text-sm text-muted-foreground">
            <span className="font-medium text-foreground">
              {vm.repository?.displayName}
            </span>{' '}
            · <span className="font-mono text-xs">{vm.repository?.repoId}</span> ·{' '}
            {formatWeekRange(vm.filters.fromWeek, vm.filters.toWeek)}
          </p>
        </div>
        {vm.isFetching ? (
          <span className="inline-flex items-center gap-1.5 text-xs text-muted-foreground">
            <Spinner className="size-3" />
            Đang cập nhật…
          </span>
        ) : null}
      </div>

      {vm.hasPartialError ? (
        <QueryError
          title="Một phần dữ liệu chưa tải được"
          message={errorMessage(vm.error)}
          onRetry={refresh}
        />
      ) : null}

      <FilterBar
        filters={vm.filters}
        repositories={vm.repositories}
        weekOptions={vm.weekOptions}
        activePreset={vm.activePreset}
        actions={vm.actions}
        disabled={vm.status === 'loading'}
      />

      {vm.status === 'error' ? (
        <QueryError message={errorMessage(vm.error)} onRetry={refresh} />
      ) : (
        <>
          <KpiCards
            kpis={vm.kpis}
            riskWeek={vm.filters.riskWeek}
            isLoading={vm.status === 'loading'}
          />

          <div className="grid gap-3 xl:grid-cols-2">
            <ChartCard
              title="Entropy chuẩn hóa theo tuần"
              description="0 = thay đổi tập trung, 1 = phân tán đều"
            >
              <ChartBody
                isLoading={vm.queryStates.entropy.isLoading}
                error={vm.queryStates.entropy.error}
                isEmpty={vm.entropySeries.length === 0}
                emptyTitle="Chưa có dữ liệu entropy"
                emptyDescription="Repository này chưa có tuần nào được tính entropy trong khoảng đã chọn."
                onRetry={refresh}
              >
                <EntropyChart data={vm.entropySeries} />
              </ChartBody>
            </ChartCard>

            <ChartCard
              title="Code Churn theo tuần"
              description="Dòng thêm và dòng xóa theo tuần"
            >
              <ChartBody
                isLoading={vm.queryStates.churn.isLoading}
                error={vm.queryStates.churn.error}
                isEmpty={vm.churnSeries.length === 0}
                emptyTitle="Chưa có dữ liệu churn"
                emptyDescription="Chưa có hoạt động thay đổi mã nguồn trong khoảng đã chọn."
                onRetry={refresh}
              >
                <ChurnChart data={vm.churnSeries} />
              </ChartBody>
            </ChartCard>

            <ChartCard
              title="Hoạt động commit theo tuần"
              description="Số commit và commit sửa lỗi (nhãn proxy)"
            >
              <ChartBody
                isLoading={vm.queryStates.commits.isLoading}
                error={vm.queryStates.commits.error}
                isEmpty={vm.commitSeries.length === 0}
                emptyTitle="Chưa có dữ liệu commit"
                emptyDescription="Chưa có commit nào trong khoảng đã chọn."
                onRetry={refresh}
              >
                <CommitActivityChart data={vm.commitSeries} />
              </ChartBody>
            </ChartCard>

            <ChartCard
              title="Commit theo tác giả (top 8)"
              description="Xếp theo số commit trong khoảng đã chọn"
            >
              <ChartBody
                isLoading={vm.queryStates.authors.isLoading}
                error={vm.queryStates.authors.error}
                isEmpty={vm.authorSeries.length === 0}
                emptyTitle="Chưa có dữ liệu tác giả"
                emptyDescription="Chưa có hoạt động commit theo tác giả trong khoảng đã chọn."
                onRetry={refresh}
              >
                <TopAuthorsChart data={vm.authorSeries} />
              </ChartBody>
            </ChartCard>
          </div>

          <div className="flex flex-col gap-2">
            {vm.queryStates.risk.isLoading ? (
              <Skeleton className="h-[420px] rounded-xl" />
            ) : vm.queryStates.risk.error ? (
              <QueryError
                title="Không tải được bảng xếp hạng rủi ro"
                message={errorMessage(vm.queryStates.risk.error)}
                onRetry={refresh}
              />
            ) : (
              <RiskTable
                rows={vm.riskRows}
                weekStart={vm.filters.riskWeek}
                modelVersion={vm.riskModelVersion}
                onSelect={setSelectedFile}
              />
            )}
          </div>
        </>
      )}

      <RiskDetailSheet
        row={selectedFile}
        open={selectedFile !== null}
        onOpenChange={(open) => {
          if (!open) setSelectedFile(null)
        }}
      />
    </div>
  )
}
