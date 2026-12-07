import { describe, expect, it } from 'vitest'
import type { Repository } from '@/domain/models'
import {
  applyRangePreset,
  detectRangePreset,
  resolveFilters,
} from './filterLogic'

const repo: Repository = {
  repoId: 'repo',
  displayName: 'repo',
  cloneUrl: '',
  description: '',
  enabled: true,
  earliestWeek: '2026-05-25',
  latestWeek: '2026-11-16',
}

describe('dashboard filter logic', () => {
  it('defaults to the last 12 weeks with the latest risk week', () => {
    const filters = resolveFilters([repo], {})
    expect(filters).toEqual({
      repoId: 'repo',
      fromWeek: '2026-08-31',
      toWeek: '2026-11-16',
      riskWeek: '2026-11-16',
    })
  })

  it('falls back to the first repository when the param is unknown', () => {
    const filters = resolveFilters([repo], { repo: 'missing' })
    expect(filters?.repoId).toBe('repo')
  })

  it('falls back when from is after to', () => {
    const filters = resolveFilters([repo], {
      from: '2026-11-16',
      to: '2026-11-09',
    })
    expect(filters?.fromWeek).toBe('2026-08-24')
    expect(filters?.toWeek).toBe('2026-11-09')
  })

  it('clamps the risk week into the selected range', () => {
    const filters = resolveFilters([repo], {
      from: '2026-10-05',
      to: '2026-11-09',
      week: '2026-11-16',
    })
    expect(filters?.riskWeek).toBe('2026-11-09')
  })

  it('detects and applies a 26-week preset', () => {
    const filters = resolveFilters([repo], {})
    expect(filters).not.toBeNull()
    if (!filters) return
    const preset = applyRangePreset(filters, repo, 26)
    expect(preset.fromWeek).toBe('2026-05-25')
    expect(detectRangePreset(preset, repo)).toBe(26)
  })
})
