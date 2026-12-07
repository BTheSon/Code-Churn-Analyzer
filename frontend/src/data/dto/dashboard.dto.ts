export interface RepositoryDto {
  repo_id: string
  display_name?: string | null
  clone_url?: string | null
  description?: string | null
  enabled?: boolean | null
  earliest_week?: string | null
  latest_week?: string | null
}

export interface WeeklyEntropyDto {
  repo?: string
  week_start: string
  n_files: number
  total_churn: number
  entropy_raw?: number | null
  entropy_norm?: number | null
}

export interface WeeklyChurnDto {
  week_start: string
  added: number
  deleted: number
  churn_abs?: number | null
}

export interface WeeklyCommitsDto {
  week_start: string
  commits: number
  bugfix_commits?: number | null
}

export interface AuthorActivityDto {
  author_id?: string
  author_name: string
  commits: number
  added?: number | null
  deleted?: number | null
}

export interface FileRiskDto {
  repo?: string
  week_start: string
  file_path: string
  risk_score: number
  churn_rel?: number | null
  churn_abs?: number | null
  churn_count?: number | null
  n_authors?: number | null
  entropy_contrib?: number | null
  model_version?: string | null
}

export type RiskRankingResponseDto =
  | FileRiskDto[]
  | {
      items?: FileRiskDto[]
      model_version?: string | null
    }

export interface PipelineRecordCountsDto {
  file_changes: number
  file_week_metrics: number
  file_week_risk: number
  repo_week_entropy: number
  daily_activity: number
  total: number
}

export interface PipelineHealthDto {
  status: 'ok' | 'degraded'
  service: string
  version: string
  checked_at: string
  pipeline: {
    status: 'healthy' | 'stale' | 'no_data' | 'unknown'
    last_updated: string | null
    stale_after_minutes: number
    record_counts: PipelineRecordCountsDto
  } | null
  dependencies: Array<{
    name: string
    status: 'ok' | 'error'
    detail?: string | null
  }>
}
