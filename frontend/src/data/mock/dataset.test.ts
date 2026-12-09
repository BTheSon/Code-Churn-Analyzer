import { describe, expect, it } from 'vitest'
import { getMockDataset } from './dataset'

describe('mock dataset', () => {
  it('is deterministic and covers 26 weeks', () => {
    const first = getMockDataset()
    const second = getMockDataset()
    expect(first).toBe(second)
    expect(first.weeks).toHaveLength(26)
    expect(first.repositories).toHaveLength(5)
  })

  it('keeps churn and entropy invariants', () => {
    const dataset = getMockDataset()
    dataset.byRepo.forEach((repo) => {
      repo.churn.forEach((row) => {
        expect(row.churnAbs).toBe(row.added + row.deleted)
      })
      repo.entropy.forEach((row) => {
        if (row.nFiles === 0) {
          expect(row.entropyNorm).toBeNull()
        } else if (row.nFiles === 1) {
          expect(row.entropyNorm).toBe(0)
        } else {
          expect(row.entropyNorm).not.toBeNull()
          expect(row.entropyNorm).toBeGreaterThanOrEqual(0)
          expect(row.entropyNorm).toBeLessThanOrEqual(1)
        }
      })
    })
  })

  it('contains deliberate empty and single-file weeks for sqlite', () => {
    const sqlite = getMockDataset().byRepo.get('sqlite_sqlite')
    expect(sqlite?.entropy[3]?.nFiles).toBe(1)
    expect(sqlite?.entropy[3]?.entropyNorm).toBe(0)
    expect(sqlite?.entropy[9]?.nFiles).toBe(0)
    expect(sqlite?.entropy[9]?.entropyNorm).toBeNull()
  })

  it('sorts every risk week by descending score', () => {
    const dataset = getMockDataset()
    dataset.byRepo.forEach((repo) => {
      repo.riskByWeek.forEach((rows) => {
        const scores = rows.map((row) => row.riskScore)
        const sorted = [...scores].sort((left, right) => right - left)
        expect(scores).toEqual(sorted)
      })
    })
  })
})
