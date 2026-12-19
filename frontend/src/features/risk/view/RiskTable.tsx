import { useMemo, useState } from 'react'
import {
  ArrowDownIcon,
  ArrowUpDownIcon,
  ArrowUpIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  SearchIcon,
} from 'lucide-react'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import {
  InputGroup,
  InputGroupAddon,
  InputGroupInput,
} from '@/components/ui/input-group'
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { EmptyState } from '@/shared/components/DataState'
import { formatInteger, formatPercent, formatScore } from '@/shared/lib/format'
import { formatWeek } from '@/shared/lib/weeks'
import type { RankedFileRisk } from '@/features/dashboard/model/selectors'
import { getRiskLevel } from './RiskScoreBadge'

type SortKey = 'rank' | 'filePath' | 'riskScore' | 'churnRel' | 'churnAbs' | 'nAuthors'
type SortDirection = 'asc' | 'desc'

const COLUMNS: Array<{ key: SortKey; label: string; align?: 'right' }> = [
  { key: 'rank', label: 'Hạng' },
  { key: 'filePath', label: 'Tệp' },
  { key: 'riskScore', label: 'Điểm rủi ro', align: 'right' },
  { key: 'churnRel', label: 'Churn tương đối', align: 'right' },
  { key: 'churnAbs', label: 'Churn tuyệt đối', align: 'right' },
  { key: 'nAuthors', label: 'Số tác giả', align: 'right' },
]

function compareNullableNumber(
  left: number | null,
  right: number | null,
  direction: SortDirection,
): number {
  if (left === null && right === null) return 0
  if (left === null) return 1
  if (right === null) return -1
  return direction === 'asc' ? left - right : right - left
}

export function RiskTable({
  rows,
  weekStart,
  modelVersion,
  onSelect,
}: {
  rows: RankedFileRisk[]
  weekStart: string
  modelVersion: string
  onSelect: (row: RankedFileRisk) => void
}) {
  const [query, setQuery] = useState('')
  const [sortKey, setSortKey] = useState<SortKey>('riskScore')
  const [sortDirection, setSortDirection] = useState<SortDirection>('desc')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(10)

  const filteredRows = useMemo(() => {
    const normalizedQuery = query.trim().toLowerCase()
    const filtered = normalizedQuery
      ? rows.filter((row) => row.filePath.toLowerCase().includes(normalizedQuery))
      : rows

    return [...filtered].sort((left, right) => {
      if (sortKey === 'filePath') {
        const result = left.filePath.localeCompare(right.filePath)
        return sortDirection === 'asc' ? result : -result
      }
      if (sortKey === 'rank') {
        return sortDirection === 'asc'
          ? left.rank - right.rank
          : right.rank - left.rank
      }
      if (sortKey === 'churnRel' || sortKey === 'churnAbs' || sortKey === 'nAuthors') {
        return compareNullableNumber(left[sortKey], right[sortKey], sortDirection)
      }
      const leftValue = left[sortKey]
      const rightValue = right[sortKey]
      return sortDirection === 'asc'
        ? Number(leftValue) - Number(rightValue)
        : Number(rightValue) - Number(leftValue)
    })
  }, [query, rows, sortDirection, sortKey])

  const totalPages = Math.max(1, Math.ceil(filteredRows.length / pageSize))
  const safePage = Math.min(page, totalPages)
  const pageRows = filteredRows.slice(
    (safePage - 1) * pageSize,
    safePage * pageSize,
  )
  const rangeStart = filteredRows.length === 0 ? 0 : (safePage - 1) * pageSize + 1
  const rangeEnd = Math.min(safePage * pageSize, filteredRows.length)

  const toggleSort = (key: SortKey) => {
    if (sortKey === key) {
      setSortDirection((current) => (current === 'asc' ? 'desc' : 'asc'))
    } else {
      setSortKey(key)
      setSortDirection(key === 'filePath' || key === 'rank' ? 'asc' : 'desc')
    }
    setPage(1)
  }

  const SortIcon =
    sortDirection === 'asc' ? ArrowUpIcon : ArrowDownIcon

  return (
    <Card className="gap-0 py-0">
      <CardHeader className="flex flex-col gap-3 border-b px-4 py-3 lg:flex-row lg:items-center lg:justify-between">
        <div className="flex flex-col gap-0.5">
          <CardTitle className="text-sm font-semibold">
            Bảng xếp hạng rủi ro của tệp
          </CardTitle>
          <CardDescription className="text-xs">
            Tuần {formatWeek(weekStart)}
            {modelVersion ? ` · Mô hình ${modelVersion}` : ''}
          </CardDescription>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <InputGroup className="h-8 w-full sm:w-[260px]">
            <InputGroupAddon>
              <SearchIcon aria-hidden="true" />
            </InputGroupAddon>
            <InputGroupInput
              value={query}
              onChange={(event) => {
                setQuery(event.target.value)
                setPage(1)
              }}
              placeholder="Tìm theo đường dẫn tệp..."
              aria-label="Tìm kiếm theo đường dẫn tệp"
            />
          </InputGroup>
          <Select
            value={String(pageSize)}
            onValueChange={(value) => {
              setPageSize(Number(value))
              setPage(1)
            }}
          >
            <SelectTrigger size="sm" className="w-[92px]" aria-label="Số dòng mỗi trang">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                {[10, 25, 50].map((size) => (
                  <SelectItem key={size} value={String(size)}>
                    {size} dòng
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>
        </div>
      </CardHeader>

      <CardContent className="px-0">
        {filteredRows.length === 0 ? (
          <div className="p-4">
            <EmptyState
              title="Chưa có dữ liệu rủi ro"
              description={
                query
                  ? 'Không có tệp nào khớp với từ khóa tìm kiếm.'
                  : 'Tuần đã chọn chưa có kết quả xếp hạng rủi ro.'
              }
            />
          </div>
        ) : (
          <>
            <div className="overflow-x-auto">
              <Table>
                <TableHeader>
                  <TableRow>
                    {COLUMNS.map((column) => (
                      <TableHead
                        key={column.key}
                        className={column.align === 'right' ? 'text-right' : undefined}
                        aria-sort={
                          sortKey === column.key
                            ? sortDirection === 'asc'
                              ? 'ascending'
                              : 'descending'
                            : 'none'
                        }
                      >
                        <Button
                          variant="ghost"
                          size="sm"
                          className="-ml-2 h-7 gap-1 px-2 text-xs font-medium"
                          onClick={() => toggleSort(column.key)}
                        >
                          {column.label}
                          {sortKey === column.key ? (
                            <SortIcon data-icon="inline-end" />
                          ) : (
                            <ArrowUpDownIcon
                              data-icon="inline-end"
                              className="opacity-40"
                            />
                          )}
                        </Button>
                      </TableHead>
                    ))}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {pageRows.map((row) => {
                    const level = getRiskLevel(row.riskScore)
                    return (
                      <TableRow
                        key={`${row.weekStart}:${row.filePath}`}
                        className="cursor-pointer"
                        onClick={() => onSelect(row)}
                      >
                        <TableCell className="font-mono text-xs text-muted-foreground">
                          {row.rank}
                        </TableCell>
                        <TableCell className="max-w-[420px]">
                          <button
                            type="button"
                            className="block w-full truncate text-left font-mono text-xs hover:underline"
                            title={row.filePath}
                            onClick={(event) => {
                              event.stopPropagation()
                              onSelect(row)
                            }}
                          >
                            {row.filePath}
                          </button>
                        </TableCell>
                        <TableCell className="text-right">
                          <div className="flex items-center justify-end gap-2">
                            <span className="font-mono text-xs tabular-nums">
                              {formatScore(row.riskScore)}
                            </span>
                            <span
                              className="h-1.5 w-14 overflow-hidden rounded-full bg-muted"
                              aria-hidden="true"
                            >
                              <span
                                className={
                                  level === 'high'
                                    ? 'block h-full rounded-full bg-destructive'
                                    : level === 'medium'
                                      ? 'block h-full rounded-full bg-warning'
                                      : 'block h-full rounded-full bg-success'
                                }
                                style={{ width: `${row.riskScore * 100}%` }}
                              />
                            </span>
                          </div>
                        </TableCell>
                        <TableCell className="text-right font-mono text-xs tabular-nums">
                          {formatPercent(row.churnRel)}
                        </TableCell>
                        <TableCell className="text-right font-mono text-xs tabular-nums">
                          {formatInteger(row.churnAbs)}
                        </TableCell>
                        <TableCell className="text-right font-mono text-xs tabular-nums">
                          {formatInteger(row.nAuthors)}
                        </TableCell>
                      </TableRow>
                    )
                  })}
                </TableBody>
              </Table>
            </div>

            <div className="flex flex-col gap-2 border-t px-4 py-3 sm:flex-row sm:items-center sm:justify-between">
              <p className="text-xs text-muted-foreground">
                Hiển thị {rangeStart}–{rangeEnd} / {formatInteger(filteredRows.length)} tệp
              </p>
              <div className="flex items-center gap-2">
                <Button
                  variant="outline"
                  size="icon-sm"
                  onClick={() => setPage(Math.max(1, safePage - 1))}
                  disabled={safePage <= 1}
                  aria-label="Trang trước"
                >
                  <ChevronLeftIcon />
                </Button>
                <span className="text-xs text-muted-foreground">
                  Trang {safePage}/{totalPages}
                </span>
                <Button
                  variant="outline"
                  size="icon-sm"
                  onClick={() => setPage(Math.min(totalPages, safePage + 1))}
                  disabled={safePage >= totalPages}
                  aria-label="Trang sau"
                >
                  <ChevronRightIcon />
                </Button>
              </div>
            </div>
          </>
        )}
      </CardContent>
    </Card>
  )
}
