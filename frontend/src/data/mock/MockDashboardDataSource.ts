import type {
  AuthorActivity,
  FileRisk,
  PipelineHealth,
  PipelineRecordCounts,
  Repository,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import type { DashboardDataSource } from '@/domain/ports/DashboardDataSource'
import { getMockDataset } from './dataset'

type MockScenario = 'normal' | 'empty' | 'error' | 'stale'

const scenario = (import.meta.env.VITE_MOCK_SCENARIO ?? 'normal') as MockScenario
const latencyMs = Number(import.meta.env.VITE_MOCK_LATENCY_MS ?? 400)

function waitForMockLatency(ms = latencyMs): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, Number.isFinite(ms) ? ms : 0)
  })
}

function inRange(weekStart: string, fromWeek: string, toWeek: string): boolean {
  return weekStart >= fromWeek && weekStart <= toWeek
}

const MOCK_RECORD_COUNTS: PipelineRecordCounts = {
  fileChanges: 27_584_454,
  fileWeekMetrics: 13_657_304,
  fileWeekRisk: 13_657_304,
  repoWeekEntropy: 8_968,
  dailyActivity: 4_821_337,
  total: 59_729_367,
}

const EMPTY_RECORD_COUNTS: PipelineRecordCounts = {
  fileChanges: 0,
  fileWeekMetrics: 0,
  fileWeekRisk: 0,
  repoWeekEntropy: 0,
  dailyActivity: 0,
  total: 0,
}

export class MockDashboardDataSource implements DashboardDataSource {
  private async prepare(): Promise<void> {
    await waitForMockLatency()
    if (scenario === 'error') {
      throw new Error('Không kết nối được nguồn dữ liệu (mock scenario: error).')
    }
  }

  async listRepositories(): Promise<Repository[]> {
    await this.prepare()
    return getMockDataset().repositories
  }

  async getWeeklyEntropy(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyEntropy[]> {
    await this.prepare()
    if (scenario === 'empty') return []
    const repo = getMockDataset().byRepo.get(repoId)
    if (!repo) return []
    return repo.entropy.filter((row) => inRange(row.weekStart, fromWeek, toWeek))
  }

  async getWeeklyChurn(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyChurn[]> {
    await this.prepare()
    if (scenario === 'empty') return []
    const repo = getMockDataset().byRepo.get(repoId)
    if (!repo) return []
    return repo.churn.filter((row) => inRange(row.weekStart, fromWeek, toWeek))
  }

  async getWeeklyCommits(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyCommits[]> {
    await this.prepare()
    if (scenario === 'empty') return []
    const repo = getMockDataset().byRepo.get(repoId)
    if (!repo) return []
    return repo.commits.filter((row) => inRange(row.weekStart, fromWeek, toWeek))
  }

  async getAuthorActivity(
    repoId: string,
    fromWeek: string,
    toWeek: string,
    limit: number,
  ): Promise<AuthorActivity[]> {
    await this.prepare()
    if (scenario === 'empty') return []
    const repo = getMockDataset().byRepo.get(repoId)
    if (!repo) return []

    const aggregated = new Map<string, AuthorActivity>()
    repo.authorWeeks.forEach((row) => {
      if (!inRange(row.weekStart, fromWeek, toWeek)) return
      const current = aggregated.get(row.authorId) ?? {
        authorId: row.authorId,
        authorName: row.authorName,
        commits: 0,
        added: 0,
        deleted: 0,
      }
      current.commits += row.commits
      current.added += row.added
      current.deleted += row.deleted
      aggregated.set(row.authorId, current)
    })

    return [...aggregated.values()]
      .sort((left, right) => {
        if (right.commits !== left.commits) return right.commits - left.commits
        return left.authorName.localeCompare(right.authorName)
      })
      .slice(0, limit)
  }

  async getRiskRanking(
    repoId: string,
    weekStart: string,
    limit: number,
  ): Promise<FileRisk[]> {
    await this.prepare()
    if (scenario === 'empty') return []
    const repo = getMockDataset().byRepo.get(repoId)
    if (!repo) return []
    const rows = repo.riskByWeek.get(weekStart) ?? []
    return rows.slice(0, limit)
  }

  async getPipelineHealth(): Promise<PipelineHealth> {
    await waitForMockLatency(Math.min(latencyMs, 250))
    if (scenario === 'error') {
      throw new Error('Không kết nối được nguồn dữ liệu (mock scenario: error).')
    }
    const now = new Date()
    const isStale = scenario === 'stale'
    const isEmpty = scenario === 'empty'
    const lastUpdated = isEmpty
      ? null
      : new Date(now.getTime() - (isStale ? 125 : 7) * 60_000).toISOString()

    return {
      status: 'ok',
      service: 'github-analyst-api',
      version: '0.1.0',
      checkedAt: now.toISOString(),
      pipeline: {
        status: isEmpty ? 'no_data' : isStale ? 'stale' : 'healthy',
        lastUpdated,
        staleAfterMinutes: 30,
        recordCounts: isEmpty ? EMPTY_RECORD_COUNTS : MOCK_RECORD_COUNTS,
      },
      dependencies: [{ name: 'clickhouse', status: 'ok' }],
    }
  }
}
