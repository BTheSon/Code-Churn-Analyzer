import { useMemo } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import type {
  AuthorActivity,
  FileRisk,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import {
  buildAuthorSeries,
  buildChurnSeries,
  buildCommitSeries,
  buildEntropySeries,
  computeKpis,
  rankFiles,
} from './selectors'
import {
  useAuthorsQuery,
  useChurnQuery,
  useCommitsQuery,
  useEntropyQuery,
  useRiskQuery,
} from './queries'
import { detectRangePreset } from './filterLogic'
import { useDashboardFilters } from './useDashboardFilters'

export type DashboardStatus = 'loading' | 'error' | 'empty' | 'ready'

const EMPTY_ENTROPY: WeeklyEntropy[] = []
const EMPTY_CHURN: WeeklyChurn[] = []
const EMPTY_COMMITS: WeeklyCommits[] = []
const EMPTY_AUTHORS: AuthorActivity[] = []
const EMPTY_RISK: FileRisk[] = []

export function useDashboardViewModel() {
  const queryClient = useQueryClient()
  const filterState = useDashboardFilters()
  const filters = filterState.filters

  const entropyQuery = useEntropyQuery(filters)
  const churnQuery = useChurnQuery(filters)
  const commitsQuery = useCommitsQuery(filters)
  const authorsQuery = useAuthorsQuery(filters)
  const riskQuery = useRiskQuery(filters?.repoId, filters?.riskWeek)

  const entropyRows = entropyQuery.data ?? EMPTY_ENTROPY
  const churnRows = churnQuery.data ?? EMPTY_CHURN
  const commitRows = commitsQuery.data ?? EMPTY_COMMITS
  const authorRows = authorsQuery.data ?? EMPTY_AUTHORS
  const riskRows = riskQuery.data ?? EMPTY_RISK

  const entropySeries = useMemo(() => buildEntropySeries(entropyRows), [entropyRows])
  const churnSeries = useMemo(() => buildChurnSeries(churnRows), [churnRows])
  const commitSeries = useMemo(() => buildCommitSeries(commitRows), [commitRows])
  const authorSeries = useMemo(() => buildAuthorSeries(authorRows), [authorRows])
  const rankedRiskRows = useMemo(() => rankFiles(riskRows), [riskRows])
  const kpis = useMemo(
    () =>
      computeKpis({
        entropy: entropyRows,
        churn: churnRows,
        commits: commitRows,
        risk: riskRows,
      }),
    [churnRows, commitRows, entropyRows, riskRows],
  )

  const activePreset = useMemo(
    () =>
      filters && filterState.repo
        ? detectRangePreset(filters, filterState.repo)
        : null,
    [filters, filterState.repo],
  )

  const queries = [entropyQuery, churnQuery, commitsQuery, authorsQuery, riskQuery]
  const isLoading =
    filterState.isLoading || (Boolean(filters) && queries.some((query) => query.isLoading))
  const isFetching =
    filterState.isFetching || queries.some((query) => query.isFetching)
  const firstError =
    filterState.error ??
    entropyQuery.error ??
    churnQuery.error ??
    commitsQuery.error ??
    authorsQuery.error ??
    riskQuery.error ??
    null
  const hasData =
    entropySeries.length > 0 ||
    churnSeries.length > 0 ||
    commitSeries.length > 0 ||
    authorSeries.length > 0 ||
    rankedRiskRows.length > 0

  let status: DashboardStatus = 'ready'
  if (filterState.isError) {
    status = 'error'
  } else if (isLoading) {
    status = 'loading'
  } else if (!filters) {
    status = 'empty'
  } else if (firstError && !hasData) {
    status = 'error'
  } else if (!hasData) {
    status = 'empty'
  }

  const refresh = () => {
    void queryClient.invalidateQueries()
  }

  return {
    status,
    isFetching,
    error: firstError,
    hasPartialError: Boolean(firstError) && hasData,
    repository: filterState.repo,
    activePreset,
    filters,
    repositories: filterState.repositories,
    weekOptions: filterState.weekOptions,
    entropySeries,
    churnSeries,
    commitSeries,
    authorSeries,
    riskRows: rankedRiskRows,
    kpis,
    queryStates: {
      entropy: { isLoading: entropyQuery.isLoading, error: entropyQuery.error },
      churn: { isLoading: churnQuery.isLoading, error: churnQuery.error },
      commits: { isLoading: commitsQuery.isLoading, error: commitsQuery.error },
      authors: { isLoading: authorsQuery.isLoading, error: authorsQuery.error },
      risk: { isLoading: riskQuery.isLoading, error: riskQuery.error },
    },
    riskModelVersion: rankedRiskRows[0]?.modelVersion ?? '',
    actions: {
      ...filterState.actions,
      refresh,
    },
  }
}

export type DashboardViewModel = ReturnType<typeof useDashboardViewModel>
