export const JOB_TYPES = [
  'SIMULATION',
  'DATA_PROCESSING',
  'REPORT_GENERATION',
  'CHECKSUM',
  'BATCH_PROCESSING',
  'HEALTH_CHECK',
] as const

export const JOB_STATUSES = [
  'DRAFT', 'ACTIVE', 'PAUSED', 'ARCHIVED',
] as const

export const PRIORITIES = [
  'LOW', 'NORMAL', 'HIGH', 'CRITICAL',
] as const

export const EXECUTION_STATUSES = [
  'SCHEDULED',
  'QUEUED',
  'RUNNING',
  'SUCCEEDED',
  'FAILED',
  'RETRY_SCHEDULED',
  'CANCEL_REQUESTED',
  'CANCELLED',
  'TIMED_OUT',
  'DEAD_LETTER',
] as const

export const SCHEDULE_TYPES = [
  'ONE_TIME', 'FIXED_RATE', 'FIXED_DELAY', 'CRON',
] as const

export const SCHEDULE_STATUSES = [
  'ACTIVE', 'PAUSED', 'COMPLETED', 'CANCELLED',
] as const

export const DEPENDENCY_TYPES = [
  'ON_SUCCESS', 'ON_COMPLETION',
] as const

export type JobType = typeof JOB_TYPES[number]
export type JobStatus = typeof JOB_STATUSES[number]
export type Priority = typeof PRIORITIES[number]
export type ExecutionStatus = typeof EXECUTION_STATUSES[number]
export type ScheduleType = typeof SCHEDULE_TYPES[number]
export type ScheduleStatus = typeof SCHEDULE_STATUSES[number]
export type DependencyType = typeof DEPENDENCY_TYPES[number]
export type RetryStrategy = 'FIXED' | 'EXPONENTIAL'
export type JsonObject = Record<string, unknown>

export interface JobConfig {
  name: string
  description: string | null
  jobType: JobType
  priority: Priority
  payload: JsonObject
  timeoutSeconds: number
  maxRetries: number
  retryDelaySeconds: number
  retryStrategy: RetryStrategy
  retryMaxDelaySeconds: number
  retryJitterPercent: number
}

export interface Job extends JobConfig {
  id: number
  createdBy: number
  status: JobStatus
  version: number
  createdAt: string
  updatedAt: string
}

export interface Page<T> {
  content: T[]
  page: number
  size: number
  totalElements: number
  totalPages: number
  first: boolean
  last: boolean
}

export interface CursorPage<T> {
  items: T[]
  nextCursor: number | null
}

export interface Execution {
  executionId: string
  jobId: number
  scheduleId: number | null
  status: ExecutionStatus
  triggerType: string
  jobType: JobType
  priority: Priority
  attemptCount: number
  maxRetries: number
  payload: JsonObject
  resultPayload: unknown
  errorMessage: string | null
  scheduledAt: string | null
  startedAt: string | null
  completedAt: string | null
  nextRetryAt: string | null
  cancellationRequestedAt: string | null
  createdAt: string
  version: number
}

export interface LogEntry {
  logId: string
  attemptId: number | null
  level: string
  source: string
  message: string
  context: JsonObject
  loggedAt: string
}

export interface LogPage {
  content: LogEntry[]
  page: number
  size: number
  hasNext: boolean
  hasPrevious: boolean
}

export interface ScheduleConfig {
  scheduleType: ScheduleType
  cronExpression: string | null
  intervalSeconds: number | null
  timezone: string
  startAt: string
  endAt: string | null
  maxRuns: number | null
}

export interface Schedule extends ScheduleConfig {
  id: number
  jobId: number
  status: ScheduleStatus
  nextRunAt: string | null
  lastRunAt: string | null
  totalRuns: number
  version: number
}

export interface Dependency {
  id: number
  jobId: number
  dependsOnJobId: number
  dependencyType: DependencyType
  enabled: boolean
  createdBy: number
  version: number
}

export interface Workflow {
  workflowId: string
  requestId: string
  requestedBy: number
  targetJobId: number
  status: 'RUNNING' | 'SUCCEEDED' | 'FAILED'
    | 'CANCEL_REQUESTED' | 'CANCELLED'
  cancellationRequestedAt: string | null
  completedAt: string | null
  createdAt: string
  updatedAt: string
  version: number
}

export interface WorkflowGraph {
  workflow: Workflow
  nodes: {
    jobId: number
    topologicalIndex: number
    snapshot: {
      name: string
      jobVersion: number
      jobType: JobType
      priority: Priority
    }
    status: string
    executionId: string | null
    releasedAt: string | null
    completedAt: string | null
    version: number
  }[]
  edges: {
    jobId: number
    dependsOnJobId: number
    dependentIndex: number
    prerequisiteIndex: number
    dependencyType: DependencyType
  }[]
}
