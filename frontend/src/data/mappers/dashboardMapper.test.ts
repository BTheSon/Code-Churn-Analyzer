import { describe, expect, it } from 'vitest'
import {
  toFileRisk,
  toPipelineHealth,
  toRepository,
  toWeeklyChurn,
} from './dashboardMapper'

describe('dashboard mappers', () => {
  it('maps nullable file risk fields without turning null into zero', () => {
    const row = toFileRisk(
      {
        week_start: '2026-11-16',
        file_path: 'src/a.ts',
        risk_score: 0.81,
        churn_rel: null,
        churn_abs: 12,
        churn_count: 3,
        n_authors: 2,
        entropy_contrib: null,
        model_version: 'v1',
      },
      'repo_id',
    )
    expect(row.repoId).toBe('repo_id')
    expect(row.churnRel).toBeNull()
    expect(row.entropyContrib).toBeNull()
    expect(row.riskScore).toBe(0.81)

    const missingMetrics = toFileRisk(
      {
        week_start: '2026-11-16',
        file_path: 'src/b.ts',
        risk_score: 0.5,
        churn_rel: null,
        churn_abs: null,
        churn_count: null,
        n_authors: null,
        entropy_contrib: null,
        model_version: 'v1',
      },
      'repo_id',
    )
    expect(missingMetrics.churnAbs).toBeNull()
    expect(missingMetrics.churnCount).toBeNull()
    expect(missingMetrics.nAuthors).toBeNull()
  })

  it('keeps the churn invariant added + deleted', () => {
    const row = toWeeklyChurn({ week_start: '2026-11-16', added: 7, deleted: 4 })
    expect(row.churnAbs).toBe(11)
  })

  it('falls back to repo id for display name', () => {
    expect(
      toRepository({ repo_id: 'torvalds_linux', display_name: null }).displayName,
    ).toBe('torvalds_linux')
  })

  it('maps health counts and dependencies', () => {
    const health = toPipelineHealth({
      status: 'ok',
      service: 'api',
      version: '0.1.0',
      checked_at: '2026-11-16T10:00:00Z',
      pipeline: {
        status: 'healthy',
        last_updated: '2026-11-16T09:55:00Z',
        stale_after_minutes: 30,
        record_counts: {
          file_changes: 1,
          file_week_metrics: 2,
          file_week_risk: 3,
          repo_week_entropy: 4,
          daily_activity: 5,
          total: 15,
        },
      },
      dependencies: [{ name: 'clickhouse', status: 'ok' }],
    })
    expect(health.pipeline?.recordCounts.total).toBe(15)
    expect(health.dependencies[0]?.name).toBe('clickhouse')
  })
})
