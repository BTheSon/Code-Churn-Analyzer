import type { Repository } from '@/domain/models'
import {
  eachWeekAscending,
  weeksNewestFirst,
} from '@/shared/lib/weeks'

export const DEFAULT_RANGE_WEEKS = 12
export const RANGE_PRESETS = [4, 12, 26, 52] as const

export interface DashboardFilters {
  repoId: string
  fromWeek: string
  toWeek: string
  riskWeek: string
}

export interface FilterParams {
  repo?: string
  from?: string
  to?: string
  week?: string
}

export function weekOptionsForRepo(repo: Repository): string[] {
  if (!repo.earliestWeek || !repo.latestWeek) {
    return repo.latestWeek ? [repo.latestWeek] : []
  }
  return weeksNewestFirst(repo.earliestWeek, repo.latestWeek)
}

export function resolveFilters(
  repositories: Repository[],
  params: FilterParams,
): DashboardFilters | null {
  if (repositories.length === 0) {
    return null
  }

  const repo =
    repositories.find((item) => item.repoId === params.repo) ?? repositories[0]
  if (!repo || !repo.latestWeek) {
    return null
  }

  const weeks = eachWeekAscending(
    repo.earliestWeek || repo.latestWeek,
    repo.latestWeek,
  )
  if (weeks.length === 0) {
    return null
  }

  const toWeek =
    params.to && weeks.includes(params.to) ? params.to : repo.latestWeek
  const toIndex = weeks.indexOf(toWeek)
  const defaultFrom =
    weeks[Math.max(0, toIndex - (DEFAULT_RANGE_WEEKS - 1))] ?? weeks[0] ?? toWeek

  const fromCandidate =
    params.from && weeks.includes(params.from) ? params.from : defaultFrom
  const fromWeek = fromCandidate > toWeek ? defaultFrom : fromCandidate

  const riskWeek =
    params.week && params.week >= fromWeek && params.week <= toWeek
      ? params.week
      : toWeek

  return {
    repoId: repo.repoId,
    fromWeek,
    toWeek,
    riskWeek,
  }
}

export function filtersToParams(
  filters: DashboardFilters,
): Record<string, string> {
  return {
    repo: filters.repoId,
    from: filters.fromWeek,
    to: filters.toWeek,
    week: filters.riskWeek,
  }
}

export function defaultFiltersForRepo(repo: Repository): DashboardFilters | null {
  return resolveFilters([repo], {})
}

export function detectRangePreset(
  filters: DashboardFilters,
  repo: Repository,
): number | null {
  for (const preset of RANGE_PRESETS) {
    if (applyRangePreset(filters, repo, preset).fromWeek === filters.fromWeek) {
      return preset
    }
  }
  return null
}

export function applyRangePreset(
  filters: DashboardFilters,
  repo: Repository,
  weeksCount: number,
): DashboardFilters {
  const weeks = eachWeekAscending(
    repo.earliestWeek || repo.latestWeek,
    repo.latestWeek,
  )
  const toIndex = weeks.indexOf(filters.toWeek)
  if (toIndex < 0) {
    return filters
  }

  const fromWeek =
    weeks[Math.max(0, toIndex - (weeksCount - 1))] ?? filters.toWeek

  return {
    ...filters,
    fromWeek,
    riskWeek:
      filters.riskWeek < fromWeek || filters.riskWeek > filters.toWeek
        ? filters.toWeek
        : filters.riskWeek,
  }
}
