import type {
  AuthorActivity,
  FileRisk,
  PipelineHealth,
  Repository,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import type {
  AuthorActivityDto,
  FileRiskDto,
  PipelineHealthDto,
  RepositoryDto,
  RiskRankingResponseDto,
  WeeklyChurnDto,
  WeeklyCommitsDto,
  WeeklyEntropyDto,
} from '@/data/dto/dashboard.dto'

function asNullableNumber(value: number | null | undefined): number | null {
  if (value === null || value === undefined) return null
  return Number.isFinite(value) ? value : null
}

function asNumber(value: number | null | undefined, fallback = 0): number {
  return asNullableNumber(value) ?? fallback
}

export function toRepository(dto: RepositoryDto): Repository {
  return {
    repoId: dto.repo_id,
    displayName: dto.display_name?.trim() || dto.repo_id,
    cloneUrl: dto.clone_url ?? '',
    description: dto.description ?? '',
    enabled: dto.enabled ?? true,
    earliestWeek: dto.earliest_week ?? dto.latest_week ?? '',
    latestWeek: dto.latest_week ?? dto.earliest_week ?? '',
  }
}

export function toWeeklyEntropy(dto: WeeklyEntropyDto, repoId: string): WeeklyEntropy {
  return {
    repoId: dto.repo ?? repoId,
    weekStart: dto.week_start,
    nFiles: asNumber(dto.n_files),
    totalChurn: asNumber(dto.total_churn),
    entropyRaw: asNullableNumber(dto.entropy_raw),
    entropyNorm: asNullableNumber(dto.entropy_norm),
  }
}

export function toWeeklyChurn(dto: WeeklyChurnDto): WeeklyChurn {
  const added = asNumber(dto.added)
  const deleted = asNumber(dto.deleted)
  return {
    weekStart: dto.week_start,
    added,
    deleted,
    churnAbs: asNumber(dto.churn_abs, added + deleted),
  }
}

export function toWeeklyCommits(dto: WeeklyCommitsDto): WeeklyCommits {
  return {
    weekStart: dto.week_start,
    commits: asNumber(dto.commits),
    bugfixCommits: asNullableNumber(dto.bugfix_commits),
  }
}

export function toAuthorActivity(dto: AuthorActivityDto): AuthorActivity {
  return {
    authorId: dto.author_id ?? dto.author_name,
    authorName: dto.author_name,
    commits: asNumber(dto.commits),
    added: asNumber(dto.added),
    deleted: asNumber(dto.deleted),
  }
}

export function toFileRisk(dto: FileRiskDto, repoId: string): FileRisk {
  return {
    repoId: dto.repo ?? repoId,
    weekStart: dto.week_start,
    filePath: dto.file_path,
    riskScore: asNumber(dto.risk_score),
    churnRel: asNullableNumber(dto.churn_rel),
    churnAbs: asNullableNumber(dto.churn_abs),
    churnCount: asNullableNumber(dto.churn_count),
    nAuthors: asNullableNumber(dto.n_authors),
    entropyContrib: asNullableNumber(dto.entropy_contrib),
    modelVersion: dto.model_version ?? '',
  }
}

export function unwrapRiskRanking(
  response: RiskRankingResponseDto,
): FileRiskDto[] {
  return Array.isArray(response) ? response : (response.items ?? [])
}

export function toPipelineHealth(dto: PipelineHealthDto): PipelineHealth {
  return {
    status: dto.status,
    service: dto.service,
    version: dto.version,
    checkedAt: dto.checked_at,
    pipeline: dto.pipeline
      ? {
          status: dto.pipeline.status,
          lastUpdated: dto.pipeline.last_updated,
          staleAfterMinutes: dto.pipeline.stale_after_minutes,
          recordCounts: {
            fileChanges: dto.pipeline.record_counts.file_changes,
            fileWeekMetrics: dto.pipeline.record_counts.file_week_metrics,
            fileWeekRisk: dto.pipeline.record_counts.file_week_risk,
            repoWeekEntropy: dto.pipeline.record_counts.repo_week_entropy,
            dailyActivity: dto.pipeline.record_counts.daily_activity,
            total: dto.pipeline.record_counts.total,
          },
        }
      : null,
    dependencies: dto.dependencies.map((dependency) => ({
      name: dependency.name,
      status: dependency.status,
      detail: dependency.detail ?? undefined,
    })),
  }
}
