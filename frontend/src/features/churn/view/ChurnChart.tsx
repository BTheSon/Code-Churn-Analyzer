import {
  Bar,
  BarChart,
  CartesianGrid,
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
import type { ChurnPoint } from '@/features/dashboard/model/selectors'
import { formatCompactNumber, formatInteger } from '@/shared/lib/format'

const chartConfig = {
  added: {
    label: 'Dòng thêm',
    color: 'var(--chart-1)',
  },
  deleted: {
    label: 'Dòng xóa',
    color: 'var(--chart-2)',
  },
} satisfies ChartConfig

export function ChurnChart({ data }: { data: ChurnPoint[] }) {
  return (
    <ChartContainer
      config={chartConfig}
      className="aspect-auto h-[300px] w-full"
    >
      <BarChart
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
          width={48}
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
        <ChartLegend content={<ChartLegendContent />} />
        <Bar
          dataKey="added"
          stackId="churn"
          fill="var(--color-added)"
          radius={[0, 0, 0, 0]}
          isAnimationActive={false}
        />
        <Bar
          dataKey="deleted"
          stackId="churn"
          fill="var(--color-deleted)"
          radius={[4, 4, 0, 0]}
          isAnimationActive={false}
        />
      </BarChart>
    </ChartContainer>
  )
}
