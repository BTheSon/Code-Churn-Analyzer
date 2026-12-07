const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? '/api'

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
): Promise<T> {
  const url = new URL(`${API_BASE_URL}${path}`, window.location.origin)

  if (params) {
    Object.entries(params).forEach(([key, value]) => {
      if (value === undefined || value === '') return
      url.searchParams.set(key, String(value))
    })
  }

  const response = await fetch(url)
  if (!response.ok) {
    throw new ApiError(
      response.status,
      `Yêu cầu ${path} thất bại (HTTP ${response.status}).`,
    )
  }

  return (await response.json()) as T
}
