const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL ?? '/api').replace(
  /\/+$/,
  '',
)

export class ApiError extends Error {
  readonly status: number

  constructor(status: number, message: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
  }
}

export async function getJson<T>(
  path: string,
  params?: Record<string, string | number | undefined>,
  options?: { allowedStatuses?: number[] },
): Promise<T> {
  const url = new URL(`${API_BASE_URL}${path}`, window.location.origin)

  if (params) {
    Object.entries(params).forEach(([key, value]) => {
      if (value === undefined || value === '') return
      url.searchParams.set(key, String(value))
    })
  }

  const response = await fetch(url)
  const isAllowedStatus = options?.allowedStatuses?.includes(response.status) ?? false
  if (!response.ok && !isAllowedStatus) {
    let detailMessage = `Yêu cầu ${path} thất bại (HTTP ${response.status}).`
    try {
      const payload = (await response.json()) as { detail?: unknown }
      if (typeof payload?.detail === 'string' && payload.detail.trim()) {
        detailMessage = payload.detail
      }
    } catch {
      // Bỏ qua nếu response lỗi không phải JSON.
    }
    throw new ApiError(response.status, detailMessage)
  }

  return (await response.json()) as T
}
