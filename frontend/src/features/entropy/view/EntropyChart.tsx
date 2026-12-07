import { useMemo } from 'react'
import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceLine,
  XAxis,
  YAxis,
} from 'recharts'
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from '@/components/ui/chart'
import type { EntropyPoint } from '@/features/dashboard/model/selectors'
import { formatInteger } from '@/shared/lib/format'

const chartConfig = {
  entropy: {
    label: 'Entropy chuẩn hóa',
    color: 'var(--chart-3)',
  },
} satisfies ChartConfig

export function EntropyChart({ data }: { data: EntropyPoint[] }) {
  const average = useMemo(() => {
    const values = data
      .map((point) => point.entropy)
      .filter((value): value is number => value !== null)
    if (values.length === 0) return null
    return values.reduce((sum, value) => sum + value, 0) / values.length
  }, [data])

  return (
    <ChartContainer
      config={chartConfig}
      className="aspect-auto h-[300px] w-full"
    >
      <LineChart
        data={data}
        margin={{ top: 8, right: 12, bottom: 0, left: 0 }}
        accessibilityLayer
      >
        <CartesianGrid vertical={false} strokeDasharray="3 3" />
        <XAxis
          dataKey="label"
          tickLine={false}
          axisLine={false}
          tickMargin={8}
          minTickGap={24}
        />
        <YAxis
          domain={[0, 1]}
          ticks={[0, 0.25, 0.5, 0.75, 1]}
          tickLine={false}
          axisLine={false}
          width={36}
          tickFormatter={(value: number) => value.toFixed(2)}
        />
        <ChartTooltip
          cursor={false}
          content={
            <ChartTooltipContent
              labelFormatter={(label) => `Tuần ${label}`}
              formatter={(value, _name, item) => {
                const point = item.payload as EntropyPoint
                return (
                  <div className="flex flex-col gap-0.5 text-right">
                    <span className="font-mono font-medium">
                      {value === null || value === undefined
                        ? '—'
                        : Number(value).toFixed(3)}
                    </span>
                    <span className="text-[11px] text-muted-foreground">
                      {point.nFiles} tệp · {formatInteger(point.totalChurn)} churn
                    </span>
                  </div>
                )
              }}
            />
          }
        />
        {average !== null ? (
          <ReferenceLine
            y={average}
            stroke="var(--border)"
            strokeDasharray="4 4"
            ifOverflow="extendDomain"
          />
        ) : null}
        <Line
          dataKey="entropy"
          type="monotone"
          stroke="var(--color-entropy)"
          strokeWidth={2}
          dot={false}
          activeDot={{ r: 4 }}
          connectNulls={false}
          isAnimationActive={false}
        />
      </LineChart>
    </ChartContainer>
  )
}
