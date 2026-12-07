export interface WeeklyCommits {
  weekStart: string
  commits: number
  /** is_bugfix là nhãn proxy; null khi chưa phân loại. */
  bugfixCommits: number | null
}
