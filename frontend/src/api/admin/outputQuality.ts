import { apiClient } from '../client'
import type { OutputQualityReport } from '@/types/outputQuality'

export async function getOutputQuality(): Promise<OutputQualityReport> {
  const { data } = await apiClient.get<OutputQualityReport>('/admin/usage/output-quality')
  return data
}
