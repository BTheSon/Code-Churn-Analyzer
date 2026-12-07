export interface WeeklyEntropy {
  repoId: string
  weekStart: string
  nFiles: number
  totalChurn: number
  entropyRaw: number | null
  entropyNorm: number | null
}
