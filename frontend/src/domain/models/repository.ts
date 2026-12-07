export interface Repository {
  /** Repo id theo DEC-05 (owner_name). Không đổi sang owner/name. */
  repoId: string
  /** Tên hiển thị, chỉ dùng trong UI. */
  displayName: string
  cloneUrl: string
  description: string
  enabled: boolean
  /** Tuần có dữ liệu sớm nhất (YYYY-MM-DD, thứ Hai). */
  earliestWeek: string
  /** Tuần có dữ liệu mới nhất (YYYY-MM-DD, thứ Hai). */
  latestWeek: string
}
