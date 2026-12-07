import { useCallback, useEffect, useMemo } from 'react'
import { useSearchParams } from 'react-router-dom'
import type { Repository } from '@/domain/models'
import { clampWeek } from '@/shared/lib/weeks'
import {
  applyRangePreset,
  defaultFiltersForRepo,
  filtersToParams,
  resolveFilters,
  weekOptionsForRepo,
  type DashboardFilters,
} from './filterLogic'
import { useRepositoriesQuery } from './queries'

export interface DashboardFilterActions {
  selectRepository: (repoId: string) => void
  selectFromWeek: (week: string) => void
  selectToWeek: (week: string) => void
  selectRiskWeek: (week: string) => void
  applyPreset: (weeks: number) => void
  reset: () => void
}

export function useDashboardFilters() {
  const [searchParams, setSearchParams] = useSearchParams()
  const repositoriesQuery = useRepositoriesQuery()
  const repositories = repositoriesQuery.data ?? []
  const searchString = searchParams.toString()

  const filters = useMemo(() => {
    const params = new URLSearchParams(searchString)
    return resolveFilters(repositories, {
      repo: params.get('repo') ?? undefined,
      from: params.get('from') ?? undefined,
      to: params.get('to') ?? undefined,
      week: params.get('week') ?? undefined,
    })
  }, [repositories, searchString])

  const repo = useMemo<Repository | undefined>(() => {
    if (!filters) return undefined
    return repositories.find((item) => item.repoId === filters.repoId)
  }, [filters, repositories])

  const weekOptions = useMemo(
    () => (repo ? weekOptionsForRepo(repo) : []),
    [repo],
  )

  useEffect(() => {
    if (!filters) return
    const next = new URLSearchParams(filtersToParams(filters))
    if (next.toString() === searchString) return
    setSearchParams(next, { replace: true })
  }, [filters, searchString, setSearchParams])

  const commitFilters = useCallback(
    (next: DashboardFilters) => {
      setSearchParams(new URLSearchParams(filtersToParams(next)))
    },
    [setSearchParams],
  )

  const actions: DashboardFilterActions = useMemo(
    () => ({
      selectRepository: (repoId: string) => {
        const nextRepo = repositories.find((item) => item.repoId === repoId)
        if (!nextRepo) return
        const defaults = defaultFiltersForRepo(nextRepo)
        if (defaults) commitFilters(defaults)
      },
      selectFromWeek: (week: string) => {
        if (!filters) return
        const fromWeek = week > filters.toWeek ? filters.toWeek : week
        commitFilters({
          ...filters,
          fromWeek,
          riskWeek: clampWeek(filters.riskWeek, fromWeek, filters.toWeek),
        })
      },
      selectToWeek: (week: string) => {
        if (!filters) return
        const toWeek = week < filters.fromWeek ? filters.fromWeek : week
        commitFilters({
          ...filters,
          toWeek,
          riskWeek: clampWeek(filters.riskWeek, filters.fromWeek, toWeek),
        })
      },
      selectRiskWeek: (week: string) => {
        if (!filters) return
        commitFilters({
          ...filters,
          riskWeek: clampWeek(week, filters.fromWeek, filters.toWeek),
        })
      },
      applyPreset: (weeks: number) => {
        if (!filters || !repo) return
        commitFilters(applyRangePreset(filters, repo, weeks))
      },
      reset: () => {
        const nextRepo = repositories[0]
        if (!nextRepo) return
        const defaults = defaultFiltersForRepo(nextRepo)
        if (defaults) commitFilters(defaults)
      },
    }),
    [commitFilters, filters, repo, repositories],
  )

  return {
    filters,
    repo,
    repositories,
    weekOptions,
    isLoading: repositoriesQuery.isLoading,
    isFetching: repositoriesQuery.isFetching,
    isError: repositoriesQuery.isError,
    error: repositoriesQuery.error,
    refetch: repositoriesQuery.refetch,
    actions,
  }
}
