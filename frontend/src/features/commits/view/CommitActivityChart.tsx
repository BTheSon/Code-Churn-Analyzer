import {
  Bar,
  CartesianGrid,
  ComposedChart,
  Line,
  XAxis,
  YAxis,
} from 'recharts'
import {
  ChartContainer,
  ChartLegend,
  ChartLegendContent,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from '@/components/ui/chart'
import type { CommitPoint } from '@/features/dashboard/model/selectors'
import { formatCompactNumber, formatInteger } from '@/shared/lib/format'

const chartConfig = {
  commits: {
    label: 'Số commit',
    color: 'var(--chart-4)',
  },
  bugfix: {
    label: 'Commit sửa lỗi (proxy)',
    color: 'var(--chart-5)',
  },
} satisfies ChartConfig

export function CommitActivityChart({ data }: { data: CommitPoint[] }) {
  const hasBugfix = data.some((point) => point.bugfix !== null)

  return (
    <ChartContainer
      config={chartConfig}
      className="aspect-auto h-[300px] w-full"
    >
      <ComposedChart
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
          tickLine={false}
          axisLine={false}
          width={44}
          tickFormatter={(value: number) => formatCompactNumber(value)}
        />
        <ChartTooltip
          content={
            <ChartTooltipContent
              labelFormatter={(label) => `Tuần ${label}`}
              formatter={(value, name) => [
                formatInteger(Number(value)),
                name,
              ]}
            />
          }
        />
        {hasBugfix ? <ChartLegend content={<ChartLegendContent />} /> : null}
        <Bar
          dataKey="commits"
          fill="var(--color-commits)"
          radius={[4, 4, 0, 0]}
          isAnimationActive={false}
        />
        {hasBugfix ? (
          <Line
            dataKey="bugfix"
            type="monotone"
            stroke="var(--color-bugfix)"
            strokeWidth={2}
            dot={false}
            connectNulls={false}
            isAnimationActive={false}
          />
        ) : null}
      </ComposedChart>
    </ChartContainer>
  )
}
