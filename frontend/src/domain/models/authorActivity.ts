export interface AuthorActivity {
  /** Định danh opaque (không phải email hiển thị). */
  authorId: string
  authorName: string
  commits: number
  added: number
  deleted: number
}
