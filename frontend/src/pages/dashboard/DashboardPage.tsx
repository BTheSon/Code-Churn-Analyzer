import { DashboardView } from '@/features/dashboard/view/DashboardView'
import { useDashboardViewModel } from '@/features/dashboard/model/useDashboardViewModel'

export function DashboardPage() {
  const vm = useDashboardViewModel()
  return <DashboardView vm={vm} />
}
