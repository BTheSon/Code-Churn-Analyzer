const DAY_MS = 86_400_000

export function parseDateOnly(iso: string): Date {
  return new Date(`${iso}T00:00:00.000Z`)
}

export function toDateOnly(date: Date): string {
  return date.toISOString().slice(0, 10)
}

export function addDays(iso: string, days: number): string {
  const date = parseDateOnly(iso)
  return toDateOnly(new Date(date.getTime() + days * DAY_MS))
}

/** So sánh hai tuần dạng YYYY-MM-DD. */
export function compareWeeks(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

export function isWeekInRange(week: string, fromWeek: string, toWeek: string): boolean {
  return compareWeeks(week, fromWeek) >= 0 && compareWeeks(week, toWeek) <= 0
}

export function clampWeek(week: string, fromWeek: string, toWeek: string): string {
  if (compareWeeks(week, fromWeek) < 0) return fromWeek
  if (compareWeeks(week, toWeek) > 0) return toWeek
  return week
}

/** dd/MM/yyyy, không phụ thuộc timezone trình duyệt. */
export function formatWeek(iso: string): string {
  const [year, month, day] = iso.split('-')
  if (!year || !month || !day) return iso
  return `${day}/${month}/${year}`
}

export function formatWeekLabel(iso: string): string {
  return `Tuần ${formatWeek(iso)}`
}

export function formatWeekRange(fromWeek: string, toWeek: string): string {
  return `${formatWeek(fromWeek)} – ${formatWeek(addDays(toWeek, 6))}`
}

export function eachWeekAscending(fromWeek: string, toWeek: string): string[] {
  const weeks: string[] = []
  let current = fromWeek
  let guard = 0

  while (compareWeeks(current, toWeek) <= 0 && guard < 5000) {
    weeks.push(current)
    current = addDays(current, 7)
    guard += 1
  }

  return weeks
}

/** Danh sách tuần của một repo, mới nhất trước. */
export function weeksNewestFirst(earliestWeek: string, latestWeek: string): string[] {
  return eachWeekAscending(earliestWeek, latestWeek).reverse()
}
