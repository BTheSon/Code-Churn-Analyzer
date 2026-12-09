import type {
  AuthorActivity,
  FileRisk,
  PipelineHealth,
  Repository,
  WeeklyChurn,
  WeeklyCommits,
  WeeklyEntropy,
} from '@/domain/models'

export interface DashboardDataSource {
  listRepositories(): Promise<Repository[]>

  getWeeklyEntropy(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyEntropy[]>

  getWeeklyChurn(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyChurn[]>

  getWeeklyCommits(
    repoId: string,
    fromWeek: string,
    toWeek: string,
  ): Promise<WeeklyCommits[]>

  getAuthorActivity(
    repoId: string,
    fromWeek: string,
    toWeek: string,
    limit: number,
  ): Promise<AuthorActivity[]>

  getRiskRanking(
    repoId: string,
    weekStart: string,
    limit: number,
  ): Promise<FileRisk[]>

  getPipelineHealth(): Promise<PipelineHealth>
}
