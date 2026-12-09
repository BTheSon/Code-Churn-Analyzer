import { useIsFetching, useQueryClient } from '@tanstack/react-query'
import {
  ActivityIcon,
  GitBranchIcon,
  LayoutDashboardIcon,
  RefreshCwIcon,
} from 'lucide-react'
import { NavLink, Outlet } from 'react-router-dom'
import { Button } from '@/components/ui/button'
import { Spinner } from '@/components/ui/spinner'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import {
  usePipelineHealthQuery,
} from '@/features/dashboard/model/queries'
import {
  PipelineStatusBadge,
  type PipelineBadgeStatus,
} from '@/features/pipeline/view/PipelineStatusBadge'
import { formatDateTime, formatRelativeTime } from '@/shared/lib/format'
import { cn } from '@/lib/utils'

const NAV_ITEMS = [
  { to: '/', label: 'Tổng quan', icon: LayoutDashboardIcon, end: true },
  { to: '/pipeline', label: 'Giám sát dữ liệu', icon: ActivityIcon, end: false },
]

export function AppShell() {
  const queryClient = useQueryClient()
  const fetchingCount = useIsFetching()
  const healthQuery = usePipelineHealthQuery()
  const health = healthQuery.data
  const lastUpdated = health?.pipeline?.lastUpdated ?? null

  const status: PipelineBadgeStatus = healthQuery.isLoading
    ? 'loading'
    : healthQuery.isError
      ? 'error'
      : (health?.pipeline?.status ?? 'unknown')

  return (
    <div className="flex min-h-dvh flex-col">
      <header className="bg-header text-header-foreground">
        <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-4 px-4 py-4 sm:px-6 lg:flex-row lg:items-center lg:justify-between">
          <div className="flex items-center gap-3">
            <div className="flex size-10 shrink-0 items-center justify-center rounded-lg bg-header-foreground/10">
              <GitBranchIcon className="size-5" aria-hidden="true" />
            </div>
            <div className="min-w-0">
              <p className="truncate font-heading text-base font-semibold sm:text-lg">
                GitHub Activity &amp; Code Churn Analyzer
              </p>
              <p className="text-xs text-header-foreground/70">
                Phân tích hoạt động và biến động mã nguồn
              </p>
            </div>
          </div>

          <nav className="flex items-center gap-1" aria-label="Điều hướng chính">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon
              return (
                <NavLink
                  key={item.to}
                  to={item.to}
                  end={item.end}
                  className={({ isActive }) =>
                    cn(
                      'inline-flex items-center gap-2 rounded-lg px-3 py-2 text-sm font-medium transition-colors [&>svg]:size-4',
                      isActive
                        ? 'bg-header-foreground/15 text-header-foreground'
                        : 'text-header-foreground/70 hover:bg-header-foreground/10 hover:text-header-foreground',
                    )
                  }
                >
                  <Icon aria-hidden="true" />
                  {item.label}
                </NavLink>
              )
            })}
          </nav>

          <div className="flex flex-wrap items-center gap-3">
            <PipelineStatusBadge status={status} />
            <Tooltip>
              <TooltipTrigger asChild>
                <button
                  type="button"
                  className="text-left text-xs text-header-foreground/70"
                >
                  Cập nhật lần cuối:{' '}
                  <span className="font-medium text-header-foreground">
                    {formatRelativeTime(lastUpdated)}
                  </span>
                </button>
              </TooltipTrigger>
              <TooltipContent side="bottom">
                {formatDateTime(lastUpdated)} (UTC)
              </TooltipContent>
            </Tooltip>
            <Button
              variant="secondary"
              size="sm"
              onClick={() => {
                void queryClient.invalidateQueries()
              }}
              disabled={fetchingCount > 0}
            >
              {fetchingCount > 0 ? (
                <Spinner data-icon="inline-start" />
              ) : (
                <RefreshCwIcon data-icon="inline-start" />
              )}
              Làm mới
            </Button>
          </div>
        </div>
      </header>

      <main className="mx-auto w-full max-w-[1440px] flex-1 px-4 py-6 sm:px-6">
        <Outlet />
      </main>

      <footer className="border-t bg-card">
        <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-1 px-4 py-4 text-xs text-muted-foreground sm:flex-row sm:items-center sm:justify-between sm:px-6">
          <p>Code Churn Analyzer · Dữ liệu phân tích từ ClickHouse</p>
          <p>API chỉ đọc · Tuần bắt đầu thứ Hai (UTC)</p>
        </div>
      </footer>
    </div>
  )
}
