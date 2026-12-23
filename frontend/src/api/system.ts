import axios from 'axios'

import { apiClient } from './client'

import type {
  SystemInfo,
  HealthResponse,
  InfrastructureHealth,
} from '../types/system'

export async function getSystemInfo(): Promise<SystemInfo> {
  const response = await apiClient.get<SystemInfo>(
    '/system/info',
  )

  return response.data
}

export async function getSystemHealth(): Promise<HealthResponse> {
  const response = await axios.get<HealthResponse>(
    '/actuator/health',
    {
      timeout: 15000,
      validateStatus: (status) =>
        status === 200 || status === 503,
    },
  )

  return response.data
}

export async function getInfrastructureHealth():
  Promise<InfrastructureHealth> {

  const response =
    await apiClient.get<InfrastructureHealth>(
      '/system/infrastructure',
    )

  return response.data
}
