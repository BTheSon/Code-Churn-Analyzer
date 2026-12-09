export interface WeeklyChurn {
  weekStart: string
  added: number
  deleted: number
  /** Bất biến: churnAbs = added + deleted. */
  churnAbs: number
}
