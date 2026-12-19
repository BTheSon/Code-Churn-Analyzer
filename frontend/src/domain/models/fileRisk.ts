export interface FileRisk {
  repoId: string
  weekStart: string
  filePath: string
  /** 0..1, không mặc định là xác suất đã hiệu chuẩn. */
  riskScore: number
  /** 0..1 ratio; null khi LOC = 0/NULL/âm. */
  churnRel: number | null
  churnAbs: number | null
  churnCount: number | null
  nAuthors: number | null
  entropyContrib: number | null
  modelVersion: string
}
