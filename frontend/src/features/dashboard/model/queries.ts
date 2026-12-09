import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { useDataSource } from '@/data/provider'
import type { DashboardFilters } from './filterLogic'

export const RISK_ROW_LIMIT = 100
export const TOP_AUTHOR_LIMIT = 8

export const queryKeys = {
  repositories: ['repositories'] as const,
  entropy: (filters: DashboardFilters) =>
    ['entropy', filters.repoId, filters.fromWeek, filters.toWeek] as const,
  churn: (filters: DashboardFilters) =>
    ['churn-weekly', filters.repoId, filters.fromWeek, filters.toWeek] as const,
  commits: (filters: DashboardFilters) =>
    ['commits-weekly', filters.repoId, filters.fromWeek, filters.toWeek] as const,
  authors: (filters: DashboardFilters) =>
    ['authors', filters.repoId, filters.fromWeek, filters.toWeek] as const,
  risk: (repoId: string, week: string) =>
    ['risk-ranking', repoId, week] as const,
  pipelineHealth: ['pipeline-health'] as const,
}

export function useRepositoriesQuery() {
  const source = useDataSource()
  return useQuery({
    queryKey: queryKeys.repositories,
    queryFn: () => source.listRepositories(),
    staleTime: 60_000,
  })
}

export function useEntropyQuery(filters: DashboardFilters | null) {
  const source = useDataSource()
  return useQuery({
    queryKey: filters ? queryKeys.entropy(filters) : (['entropy', 'none'] as const),
    queryFn: () =>
      filters
        ? source.getWeeklyEntropy(filters.repoId, filters.fromWeek, filters.toWeek)
        : Promise.resolve([]),
    enabled: Boolean(filters),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  })
}

export function useChurnQuery(filters: DashboardFilters | null) {
  const source = useDataSource()
  return useQuery({
    queryKey: filters ? queryKeys.churn(filters) : (['churn-weekly', 'none'] as const),
    queryFn: () =>
      filters
        ? source.getWeeklyChurn(filters.repoId, filters.fromWeek, filters.toWeek)
        : Promise.resolve([]),
    enabled: Boolean(filters),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  })
}

export function useCommitsQuery(filters: DashboardFilters | null) {
  const source = useDataSource()
  return useQuery({
    queryKey: filters
      ? queryKeys.commits(filters)
      : (['commits-weekly', 'none'] as const),
    queryFn: () =>
      filters
        ? source.getWeeklyCommits(filters.repoId, filters.fromWeek, filters.toWeek)
        : Promise.resolve([]),
    enabled: Boolean(filters),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  })
}

export function useAuthorsQuery(filters: DashboardFilters | null) {
  const source = useDataSource()
  return useQuery({
    queryKey: filters ? queryKeys.authors(filters) : (['authors', 'none'] as const),
    queryFn: () =>
      filters
        ? source.getAuthorActivity(
            filters.repoId,
            filters.fromWeek,
            filters.toWeek,
            TOP_AUTHOR_LIMIT,
          )
        : Promise.resolve([]),
    enabled: Boolean(filters),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  })
}

export function useRiskQuery(repoId: string | undefined, week: string | undefined) {
  const source = useDataSource()
  return useQuery({
    queryKey:
      repoId && week
        ? queryKeys.risk(repoId, week)
        : (['risk-ranking', 'none'] as const),
    queryFn: () =>
      repoId && week
        ? source.getRiskRanking(repoId, week, RISK_ROW_LIMIT)
        : Promise.resolve([]),
    enabled: Boolean(repoId && week),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  })
}

export function usePipelineHealthQuery() {
  const source = useDataSource()
  return useQuery({
    queryKey: queryKeys.pipelineHealth,
    queryFn: () => source.getPipelineHealth(),
    staleTime: 30_000,
    refetchInterval: 60_000,
  })
}
