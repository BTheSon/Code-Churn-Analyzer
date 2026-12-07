import {
  Bar,
  BarChart,
  CartesianGrid,
  XAxis,
  YAxis,
} from 'recharts'
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from '@/components/ui/chart'
import type { AuthorPoint } from '@/features/dashboard/model/selectors'
import { formatInteger, formatPercent } from '@/shared/lib/format'

const chartConfig = {
  commits: {
    label: 'Số commit',
    color: 'var(--chart-5)',
  },
} satisfies ChartConfig

export function TopAuthorsChart({ data }: { data: AuthorPoint[] }) {
  return (
    <ChartContainer
      config={chartConfig}
      className="aspect-auto h-[300px] w-full"
    >
      <BarChart
        data={data}
        layout="vertical"
        margin={{ top: 4, right: 25, bottom: 0, left: 8 }}
        accessibilityLayer
      >
        <CartesianGrid horizontal={false} strokeDasharray="3 3" />
        <XAxis
          type="number"
          tickLine={false}
          axisLine={false}
          tickFormatter={(value: number) => formatInteger(value)}
        />
        <YAxis
          type="category"
          dataKey="authorName"
          tickLine={false}
          axisLine={false}
          width={150}
          tick={{ fontSize: 11 }}
        />
        <ChartTooltip
          cursor={false}
          content={
            <ChartTooltipContent
              hideLabel
              formatter={(value, name, item) => {
                const point = item.payload as AuthorPoint
                return [
                  `${formatInteger(Number(value))} commit · ${formatPercent(point.share)}`,
                  name,
                ]
              }}
            />
          }
        />
        <Bar
          dataKey="commits"
          fill="var(--color-commits)"
          radius={[0, 4, 4, 0]}
          barSize={16}
          isAnimationActive={false}
        />
      </BarChart>
    </ChartContainer>
  )
}
