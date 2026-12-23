export interface SystemInfo {
  application: string
  service: string
  version: string
  status: string
  javaVersion: string
  virtualThreadsEnabled: boolean
}

export interface HealthResponse {
  status: string
  groups?: string[]
}

export interface InfrastructureHealth {
  overallStatus: string
  postgres: string
  kafka: string
  redis: string
}
