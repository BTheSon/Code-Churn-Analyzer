import type {
  FileRisk,
  Repository,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import { addDays, eachWeekAscending } from '@/shared/lib/weeks'
import {
  MOCK_LATEST_WEEK,
  MOCK_MODEL_VERSION,
  MOCK_NO_LOC_FILES,
  MOCK_REPO_SEEDS,
  MOCK_WEEK_COUNT,
  type MockRepoSeed,
} from './constants'

export interface MockAuthorWeek {
  weekStart: string
  authorId: string
  authorName: string
  commits: number
  added: number
  deleted: number
}

export interface MockRepoDataset {
  repository: Repository
  entropy: WeeklyEntropy[]
  churn: WeeklyChurn[]
  commits: WeeklyCommits[]
  authorWeeks: MockAuthorWeek[]
  riskByWeek: Map<string, FileRisk[]>
}

export interface MockDataset {
  repositories: Repository[]
  byRepo: Map<string, MockRepoDataset>
  weeks: string[]
}

function hashString(value: string): number {
  let hash = 2166136261
  for (let index = 0; index < value.length; index += 1) {
    hash ^= value.charCodeAt(index)
    hash = Math.imul(hash, 16777619)
  }
  return hash >>> 0
}

function mulberry32(seed: number): () => number {
  let state = seed
  return () => {
    state += 0x6d2b79f5
    let value = state
    value = Math.imul(value ^ (value >>> 15), value | 1)
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61)
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296
  }
}

function shuffle<T>(items: T[], random: () => number): T[] {
  const result = [...items]
  for (let index = result.length - 1; index > 0; index -= 1) {
    const swapIndex = Math.floor(random() * (index + 1))
    const current = result[index]
    const target = result[swapIndex]
    if (current !== undefined && target !== undefined) {
      result[index] = target
      result[swapIndex] = current
    }
  }
  return result
}

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value))
}

function round(value: number, digits = 0): number {
  const factor = 10 ** digits
  return Math.round(value * factor) / factor
}

function authorIdFor(name: string): string {
  return `author-${hashString(name).toString(36)}`
}

function buildRepoDataset(seed: MockRepoSeed): MockRepoDataset {
  const startWeek = addDays(MOCK_LATEST_WEEK, -7 * (MOCK_WEEK_COUNT - 1))
  const weeks = eachWeekAscending(startWeek, MOCK_LATEST_WEEK)
  const entropy: WeeklyEntropy[] = []
  const churn: WeeklyChurn[] = []
  const commits: WeeklyCommits[] = []
  const authorWeeks: MockAuthorWeek[] = []
  const riskByWeek = new Map<string, FileRisk[]>()

  weeks.forEach((weekStart, weekIndex) => {
    const random = mulberry32(hashString(`${seed.repoId}:${weekStart}`))
    const forcedCount = seed.forcedWeeks?.[weekIndex]
    const touchedCount =
      forcedCount ??
      clamp(
        Math.round(seed.files.length * (0.3 + random() * 0.35)),
        4,
        seed.files.length,
      )

    const spike =
      seed.repoId === 'kubernetes_kubernetes' && weekIndex === weeks.length - 6
        ? 2.6
        : 1
    const scale = seed.scale * spike
    const selectedFiles = shuffle(seed.files, random).slice(0, touchedCount)
    const dominantIndex =
      random() < 0.55 ? Math.floor(random() * Math.max(1, touchedCount)) : -1

    const touched = selectedFiles.map((filePath, fileIndex) => {
      const fileRandom = mulberry32(hashString(`${seed.repoId}:${filePath}`))
      const loc = MOCK_NO_LOC_FILES.has(filePath)
        ? 0
        : 120 + Math.floor(fileRandom() * (16000 * seed.scale + 4000))
      const dominance =
        fileIndex === dominantIndex ? 4 + random() * 5 : 1
      const added = Math.max(
        1,
        Math.round(Math.pow(0.25 + random(), 2) * 620 * scale * dominance),
      )
      const deleted = Math.max(
        0,
        Math.round(
          Math.pow(0.2 + random(), 2) * 410 * scale * dominance,
        ),
      )
      const churnAbs = added + deleted
      const churnCount = 1 + Math.floor(random() * 11)
      const maxAuthors = Math.min(5, seed.authors.length)
      const nAuthors = 1 + Math.floor(random() * maxAuthors)

      return {
        filePath,
        added,
        deleted,
        churnAbs,
        churnCount,
        nAuthors,
        loc,
        churnRel: loc > 0 ? round(churnAbs / loc, 4) : null,
      }
    })

    const addedTotal = touched.reduce((sum, item) => sum + item.added, 0)
    const deletedTotal = touched.reduce((sum, item) => sum + item.deleted, 0)
    const totalChurn = addedTotal + deletedTotal
    const nFiles = touched.length

    let entropyRaw: number | null = null
    let entropyNorm: number | null = null
    if (nFiles === 1) {
      entropyRaw = 0
      entropyNorm = 0
    } else if (nFiles > 1) {
      const raw = touched.reduce((sum, item) => {
        const probability = item.churnAbs / totalChurn
        return probability > 0 ? sum - probability * Math.log2(probability) : sum
      }, 0)
      entropyRaw = round(raw, 6)
      entropyNorm = totalChurn > 0 ? round(raw / Math.log2(nFiles), 6) : null
    }

    entropy.push({
      repoId: seed.repoId,
      weekStart,
      nFiles,
      totalChurn,
      entropyRaw,
      entropyNorm,
    })
    churn.push({
      weekStart,
      added: addedTotal,
      deleted: deletedTotal,
      churnAbs: totalChurn,
    })

    const weeklyCommits =
      touchedCount === 0 && seed.repoId === 'sqlite_sqlite'
        ? Math.round(seed.commitsPerWeek * 0.3)
        : Math.round(seed.commitsPerWeek * (0.75 + random() * 0.5))
    const bugfixCommits = Math.round(weeklyCommits * (0.08 + random() * 0.1))
    commits.push({
      weekStart,
      commits: weeklyCommits,
      bugfixCommits,
    })

    const riskRows: FileRisk[] = touched.map((item, index) => {
      const probability = totalChurn > 0 ? item.churnAbs / totalChurn : 0
      const entropyContrib =
        probability > 0 ? round(-probability * Math.log2(probability), 6) : null
      const relValue = item.churnRel ?? 0
      const baseScore =
        0.15 +
        0.35 * Math.min(relValue * 4, 1) +
        0.2 * (item.churnCount / 12) +
        0.15 * (item.nAuthors / 6) +
        0.1 * ((entropyContrib ?? 0) / 3.2) +
        0.05 * random()

      const latestWeekBoost =
        weekIndex === weeks.length - 1 && index < 5
          ? 0.95 - index * 0.035
          : 0

      return {
        repoId: seed.repoId,
        weekStart,
        filePath: item.filePath,
        riskScore: round(clamp(Math.max(baseScore, latestWeekBoost), 0, 0.995), 3),
        churnRel: item.churnRel,
        churnAbs: item.churnAbs,
        churnCount: item.churnCount,
        nAuthors: item.nAuthors,
        entropyContrib,
        modelVersion: MOCK_MODEL_VERSION,
      }
    })

    riskRows.sort((left, right) => {
      if (right.riskScore !== left.riskScore) {
        return right.riskScore - left.riskScore
      }
      return left.filePath.localeCompare(right.filePath)
    })
    riskByWeek.set(weekStart, riskRows)

    const authorCount = Math.min(
      seed.authors.length,
      3 + Math.floor(random() * Math.min(3, seed.authors.length - 2)),
    )
    const chosenAuthors = shuffle(seed.authors, random).slice(0, authorCount)
    const weights = chosenAuthors.map(() => 0.3 + random())
    const weightTotal = weights.reduce((sum, weight) => sum + weight, 0)

    chosenAuthors.forEach((authorName, index) => {
      const ratio = (weights[index] ?? 0) / weightTotal
      authorWeeks.push({
        weekStart,
        authorId: authorIdFor(authorName),
        authorName,
        commits: Math.max(1, Math.round(weeklyCommits * ratio)),
        added: Math.round(addedTotal * ratio),
        deleted: Math.round(deletedTotal * ratio),
      })
    })
  })

  const repository: Repository = {
    repoId: seed.repoId,
    displayName: seed.displayName,
    cloneUrl: seed.cloneUrl,
    description: seed.description,
    enabled: seed.enabled,
    earliestWeek: seed.earliestWeek,
    latestWeek: seed.latestWeek,
  }

  return {
    repository,
    entropy,
    churn,
    commits,
    authorWeeks,
    riskByWeek,
  }
}

let cachedDataset: MockDataset | null = null

export function getMockDataset(): MockDataset {
  if (cachedDataset) {
    return cachedDataset
  }

  const byRepo = new Map<string, MockRepoDataset>()
  const repositories: Repository[] = []

  MOCK_REPO_SEEDS.forEach((seed) => {
    const dataset = buildRepoDataset(seed)
    byRepo.set(seed.repoId, dataset)
    repositories.push(dataset.repository)
  })

  cachedDataset = {
    repositories,
    byRepo,
    weeks: eachWeekAscending(
      addDays(MOCK_LATEST_WEEK, -7 * (MOCK_WEEK_COUNT - 1)),
      MOCK_LATEST_WEEK,
    ),
  }

  return cachedDataset
}
