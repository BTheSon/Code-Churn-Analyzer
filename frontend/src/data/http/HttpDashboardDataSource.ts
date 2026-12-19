import type {
  AuthorActivity,
  FileRisk,
  PipelineHealth,
  Repository,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'
import type { DashboardDataSource } from '@/domain/ports/DashboardDataSource'
import { getJson } from '@/data/http/client'
import type {
  AuthorActivityDto,
  FileRiskDto,
  PipelineHealthDto,
  RepositoryDto,
  RiskRankingResponseDto,
  WeeklyChurnDto,
  WeeklyCommitsDto,
  WeeklyEntropyDto,
} from '@/data/dto/dashboard.dto'
import {
  toAuthorActivity,
  toFileRisk,
  toPipelineHealth,
  toRepository,
  toWeeklyChurn,
  toWeeklyCommits,
  toWeeklyEntropy,
  unwrapRiskRanking,
} from '@/data/mappers/dashboardMapper'

export class HttpDashboardDataSource implements DashboardDataSource {
  async listRepositories(): Promise<Repository[]> {
    const response = await getJson<RepositoryDto[]>('/repositories')
    return response.map(toRepository)
  }

  async getWeeklyEntropy(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyEntropy[]> {
    const response = await getJson<WeeklyEntropyDto[]>('/entropy', {
      repo: repoId,
      from: fromWeek,
      to: toWeek,
    })
    return response.map((dto) => toWeeklyEntropy(dto, repoId))
  }

  async getWeeklyChurn(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyChurn[]> {
    const response = await getJson<WeeklyChurnDto[]>('/churn-weekly', {
      repo: repoId,
      from: fromWeek,
      to: toWeek,
    })
    return response.map(toWeeklyChurn)
  }

  async getWeeklyCommits(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyCommits[]> {
    const response = await getJson<WeeklyCommitsDto[]>('/commits-weekly', {
      repo: repoId,
      from: fromWeek,
      to: toWeek,
    })
    return response.map(toWeeklyCommits)
  }

  async getAuthorActivity(
    repoId: string,
    fromWeek: string,
    toWeek: string,
    limit: number,
  ): Promise<AuthorActivity[]> {
    const response = await getJson<AuthorActivityDto[]>('/authors', {
      repo: repoId,
      from: fromWeek,
      to: toWeek,
      limit,
    })
    return response.map(toAuthorActivity)
  }

  async getRiskRanking(
    repoId: string,
    weekStart: string,
    limit: number,
  ): Promise<FileRisk[]> {
    const response = await getJson<RiskRankingResponseDto>('/risk-ranking', {
      repo: repoId,
      week: weekStart,
      limit,
    })
    return unwrapRiskRanking(response).map((dto: FileRiskDto) =>
      toFileRisk(dto, repoId),
    )
  }

  async getPipelineHealth(): Promise<PipelineHealth> {
    const response = await getJson<PipelineHealthDto>('/health', undefined, {
      allowedStatuses: [503],
    })
    return toPipelineHealth(response)
  }
}
