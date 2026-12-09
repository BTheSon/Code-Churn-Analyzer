import type {
  AuthorActivity,
  FileRisk,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import { formatWeek } from '@/shared/lib/weeks'

export const HIGH_RISK_THRESHOLD = 0.7

export interface EntropyPoint {
  weekStart: string
  label: string
  entropy: number | null
  nFiles: number
  totalChurn: number
}

export interface ChurnPoint {
  weekStart: string
  label: string
  added: number
  deleted: number
  total: number
}

export interface CommitPoint {
  weekStart: string
  label: string
  commits: number
  bugfix: number | null
}

export interface AuthorPoint extends AuthorActivity {
  share: number
}

export interface RankedFileRisk extends FileRisk {
  rank: number
}

export interface KpiSummary {
  totalCommits: number
  totalChurn: number
  averageEntropy: number | null
  entropyWeeks: number
  highRiskFiles: number
  riskThreshold: number
  commitWeeks: number
  churnWeeks: number
  riskFiles: number
}

export function buildEntropySeries(rows: WeeklyEntropy[]): EntropyPoint[] {
  return [...rows]
    .sort((left, right) => left.weekStart.localeCompare(right.weekStart))
    .map((row) => ({
      weekStart: row.weekStart,
      label: formatWeek(row.weekStart),
      entropy: row.entropyNorm,
      nFiles: row.nFiles,
      totalChurn: row.totalChurn,
    }))
}

export function buildChurnSeries(rows: WeeklyChurn[]): ChurnPoint[] {
  return [...rows]
    .sort((left, right) => left.weekStart.localeCompare(right.weekStart))
    .map((row) => ({
      weekStart: row.weekStart,
      label: formatWeek(row.weekStart),
      added: row.added,
      deleted: row.deleted,
      total: row.churnAbs,
    }))
}

export function buildCommitSeries(rows: WeeklyCommits[]): CommitPoint[] {
  return [...rows]
    .sort((left, right) => left.weekStart.localeCompare(right.weekStart))
    .map((row) => ({
      weekStart: row.weekStart,
      label: formatWeek(row.weekStart),
      commits: row.commits,
      bugfix: row.bugfixCommits,
    }))
}

export function buildAuthorSeries(rows: AuthorActivity[]): AuthorPoint[] {
  const totalCommits = rows.reduce((sum, row) => sum + row.commits, 0)
  return [...rows]
    .sort((left, right) => {
      if (right.commits !== left.commits) return right.commits - left.commits
      return left.authorName.localeCompare(right.authorName)
    })
    .map((row) => ({
      ...row,
      share: totalCommits > 0 ? row.commits / totalCommits : 0,
    }))
}

export function rankFiles(rows: FileRisk[]): RankedFileRisk[] {
  return [...rows]
    .sort((left, right) => {
      if (right.riskScore !== left.riskScore) {
        return right.riskScore - left.riskScore
      }
      return left.filePath.localeCompare(right.filePath)
    })
    .map((row, index) => ({ ...row, rank: index + 1 }))
}

export function computeKpis(input: {
  entropy: WeeklyEntropy[]
  churn: WeeklyChurn[]
  commits: WeeklyCommits[]
  risk: FileRisk[]
}): KpiSummary {
  const entropyValues = input.entropy
    .map((row) => row.entropyNorm)
    .filter((value): value is number => value !== null && Number.isFinite(value))

  const averageEntropy =
    entropyValues.length > 0
      ? entropyValues.reduce((sum, value) => sum + value, 0) /
        entropyValues.length
      : null

  return {
    totalCommits: input.commits.reduce((sum, row) => sum + row.commits, 0),
    totalChurn: input.churn.reduce((sum, row) => sum + row.churnAbs, 0),
    averageEntropy,
    entropyWeeks: entropyValues.length,
    highRiskFiles: input.risk.filter(
      (row) => row.riskScore >= HIGH_RISK_THRESHOLD,
    ).length,
    riskThreshold: HIGH_RISK_THRESHOLD,
    commitWeeks: input.commits.length,
    churnWeeks: input.churn.length,
    riskFiles: input.risk.length,
  }
}
