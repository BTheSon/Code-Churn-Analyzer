import {
  createContext,
  useContext,
  type ReactNode,
} from 'react'
import type { DashboardDataSource } from '@/domain/ports/DashboardDataSource'
import { HttpDashboardDataSource } from '@/data/http/HttpDashboardDataSource'
import { MockDashboardDataSource } from '@/data/mock/MockDashboardDataSource'

const defaultDataSource: DashboardDataSource =
  import.meta.env.VITE_DATA_SOURCE === 'api'
    ? new HttpDashboardDataSource()
    : new MockDashboardDataSource()

const DataSourceContext = createContext<DashboardDataSource | null>(null)

export function DataSourceProvider({
  children,
  value,
}: {
  children: ReactNode
  value?: DashboardDataSource
}) {
  return (
    <DataSourceContext.Provider value={value ?? defaultDataSource}>
      {children}
    </DataSourceContext.Provider>
  )
}

export function useDataSource(): DashboardDataSource {
  const source = useContext(DataSourceContext)
  if (!source) {
    throw new Error('useDataSource phải nằm trong <DataSourceProvider>.')
  }
  return source
}
