import { describe, expect, it } from 'vitest'
import type { AuthorActivity, FileRisk, WeeklyChurn, WeeklyCommits, WeeklyEntropy } from '@/domain/models'
import {
  buildAuthorSeries,
  buildChurnSeries,
  buildEntropySeries,
  computeKpis,
  rankFiles,
} from './selectors'

const entropy: WeeklyEntropy[] = [
  {
    repoId: 'repo',
    weekStart: '2026-11-09',
    nFiles: 3,
    totalChurn: 300,
    entropyRaw: 1.2,
    entropyNorm: null,
  },
  {
    repoId: 'repo',
    weekStart: '2026-11-02',
    nFiles: 1,
    totalChurn: 10,
    entropyRaw: 0,
    entropyNorm: 0,
  },
  {
    repoId: 'repo',
    weekStart: '2026-11-16',
    nFiles: 4,
    totalChurn: 400,
    entropyRaw: 1.8,
    entropyNorm: 0.9,
  },
]

const churn: WeeklyChurn[] = [
  { weekStart: '2026-11-16', added: 10, deleted: 5, churnAbs: 15 },
]
const commits: WeeklyCommits[] = [
  { weekStart: '2026-11-16', commits: 12, bugfixCommits: 2 },
]
const authors: AuthorActivity[] = [
  { authorId: 'a', authorName: 'Alice', commits: 3, added: 1, deleted: 0 },
  { authorId: 'b', authorName: 'Bob', commits: 9, added: 2, deleted: 1 },
]

function risk(filePath: string, score: number): FileRisk {
  return {
    repoId: 'repo',
    weekStart: '2026-11-16',
    filePath,
    riskScore: score,
    churnRel: null,
    churnAbs: 10,
    churnCount: 2,
    nAuthors: 1,
    entropyContrib: null,
    modelVersion: 'v1',
  }
}

describe('dashboard selectors', () => {
  it('sorts entropy series and keeps null values', () => {
    const series = buildEntropySeries(entropy)
    expect(series.map((point) => point.weekStart)).toEqual([
      '2026-11-02',
      '2026-11-09',
      '2026-11-16',
    ])
    expect(series[1]?.entropy).toBeNull()
    expect(series[0]?.entropy).toBe(0)
    expect(series[2]?.label).toBe('16/11/2026')
  })

  it('maps churn and commits without changing totals', () => {
    expect(buildChurnSeries(churn)[0]?.total).toBe(15)
    expect(buildChurnSeries(churn)[0]?.label).toBe('16/11/2026')
  })

  it('computes author share and sorts by commits', () => {
    const series = buildAuthorSeries(authors)
    expect(series[0]?.authorName).toBe('Bob')
    expect(series[0]?.share).toBeCloseTo(0.75)
  })

  it('ranks files by score and breaks ties by path', () => {
    const ranked = rankFiles([risk('b.ts', 0.8), risk('a.ts', 0.8), risk('c.ts', 0.9)])
    expect(ranked.map((row) => [row.rank, row.filePath])).toEqual([
      [1, 'c.ts'],
      [2, 'a.ts'],
      [3, 'b.ts'],
    ])
  })

  it('computes KPIs while ignoring null entropy values', () => {
    const kpis = computeKpis({
      entropy,
      churn,
      commits,
      risk: [risk('a.ts', 0.8), risk('b.ts', 0.6)],
    })
    expect(kpis.totalCommits).toBe(12)
    expect(kpis.totalChurn).toBe(15)
    expect(kpis.averageEntropy).toBeCloseTo(0.45)
    expect(kpis.entropyWeeks).toBe(2)
    expect(kpis.highRiskFiles).toBe(1)
    expect(kpis.riskThreshold).toBe(0.7)
    expect(kpis.commitWeeks).toBe(1)
    expect(kpis.churnWeeks).toBe(1)
    expect(kpis.riskFiles).toBe(2)
  })
})
