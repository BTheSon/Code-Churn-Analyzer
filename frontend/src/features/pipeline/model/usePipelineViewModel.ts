import { usePipelineHealthQuery } from '@/features/dashboard/model/queries'

export function usePipelineViewModel() {
  const query = usePipelineHealthQuery()

  return {
    health: query.data ?? null,
    isLoading: query.isLoading,
    isFetching: query.isFetching,
    isError: query.isError,
    error: query.error,
    refetch: query.refetch,
  }
}
