const integerFormatter = new Intl.NumberFormat('vi-VN', {
  maximumFractionDigits: 0,
})

const compactFormatter = new Intl.NumberFormat('vi-VN', {
  notation: 'compact',
  maximumFractionDigits: 1,
})

const dateTimeFormatter = new Intl.DateTimeFormat('vi-VN', {
  dateStyle: 'short',
  timeStyle: 'short',
  timeZone: 'UTC',
})

export function formatInteger(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return '—'
  }
  return integerFormatter.format(Math.round(value))
}

export function formatCompactNumber(value: number): string {
  return compactFormatter.format(value)
}

export function formatPercent(ratio: number | null | undefined, digits = 1): string {
  if (ratio === null || ratio === undefined || Number.isNaN(ratio)) {
    return '—'
  }
  return `${(ratio * 100).toFixed(digits)}%`
}

export function formatScore(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return '—'
  }
  return value.toFixed(3)
}

export function formatDecimal(value: number | null | undefined, digits = 2): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return '—'
  }
  return value.toFixed(digits)
}

export function formatDateTime(iso: string | null | undefined): string {
  if (!iso) {
    return '—'
  }
  const date = new Date(iso)
  if (Number.isNaN(date.getTime())) {
    return '—'
  }
  return dateTimeFormatter.format(date)
}

export function formatRelativeTime(iso: string | null | undefined, now = new Date()): string {
  if (!iso) {
    return '—'
  }
  const date = new Date(iso)
  if (Number.isNaN(date.getTime())) {
    return '—'
  }

  const diffMs = now.getTime() - date.getTime()
  if (diffMs < 0) {
    return 'vừa xong'
  }

  const minutes = Math.floor(diffMs / 60_000)
  if (minutes < 1) {
    return 'vừa xong'
  }
  if (minutes < 60) {
    return `${minutes} phút trước`
  }

  const hours = Math.floor(minutes / 60)
  if (hours < 24) {
    return `${hours} giờ trước`
  }

  const days = Math.floor(hours / 24)
  if (days < 30) {
    return `${days} ngày trước`
  }

  return dateTimeFormatter.format(date)
}
