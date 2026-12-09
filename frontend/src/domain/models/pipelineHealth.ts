export type PipelineDataStatus = 'healthy' | 'stale' | 'no_data' | 'unknown'

export interface PipelineRecordCounts {
  fileChanges: number
  fileWeekMetrics: number
  fileWeekRisk: number
  repoWeekEntropy: number
  dailyActivity: number
  total: number
}

export interface PipelineHealth {
  status: 'ok' | 'degraded'
  service: string
  version: string
  checkedAt: string
  pipeline: {
    status: PipelineDataStatus
    lastUpdated: string | null
    staleAfterMinutes: number
    recordCounts: PipelineRecordCounts
  } | null
  dependencies: Array<{
    name: string
    status: 'ok' | 'error'
    detail?: string
  }>
}
