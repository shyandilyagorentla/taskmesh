import type { User } from '../../auth/authTypes'

export const WORKER_STATUSES = [
  'REGISTERING',
  'ONLINE',
  'BUSY',
  'DRAINING',
  'OFFLINE',
  'UNHEALTHY',
] as const

export const ROLES = ['ADMIN', 'OPERATOR', 'VIEWER'] as const

export const AUDIT_ACTORS = [
  'USER', 'SYSTEM', 'WORKER', 'ANONYMOUS',
] as const

export const AUDIT_OUTCOMES = [
  'SUCCESS', 'FAILURE', 'DENIED',
] as const

export interface Slice<T> {
  content: T[]
  page: number
  size: number
  hasNext: boolean
  hasPrevious: boolean
}

export interface WorkerState {
  id: number
  workerId: string
  instanceId: string
  status: typeof WORKER_STATUSES[number]
  activeJobs: number
  maxConcurrentJobs: number
  version: number
}

export interface WorkerInventoryItem extends WorkerState {
  workerName: string
  softwareVersion: string
  heartbeatIntervalSeconds: number
  registeredAt: string
  lastHeartbeatAt: string | null
  disconnectedAt: string | null
  heartbeatOverdue: boolean
}

export interface WorkerInventory extends Slice<WorkerInventoryItem> {
  sampledAt: string
}

export interface DeadLetter {
  executionId: string
  jobId: number
  jobType: string
  priority: string
  executionEngine: string
  executionStatus: string
  status: 'OPEN' | 'REPLAYED'
  failureCode: string
  failureDescription: string
  attemptCount: number
  maxRetries: number
  maximumAttempts: number
  retryStrategy: string
  retryDelaySeconds: number
  retryMaxDelaySeconds: number
  retryJitterPercent: number
  deadLetteredAt: string
  replayExecutionId: string | null
  replayRequestedBy: number | null
  replayRequestId: string | null
  replayedAt: string | null
  executionVersion: number
  version: number
}

export interface DeadLetterPage {
  entries: DeadLetter[]
  nextCursor: string | null
  hasMore: boolean
}

export interface ReplayResponse {
  originalExecutionId: string
  replayExecutionId: string
  jobId: number
  requestId: string
  replayedAt: string
  version: number
  duplicate: boolean
}

export interface AuditSummary {
  auditId: string
  actorType: string
  actorUserId: number | null
  actorIdentifier: string
  action: string
  resourceType: string
  resourceId: string | null
  outcome: string
  description: string | null
  correlationId: string | null
  occurredAt: string
  createdAt: string
}

export interface AuditDetail {
  summary: AuditSummary
  previousState: unknown
  newState: unknown
  metadata: unknown
  contentOmitted: boolean
}

export interface ManagedUser extends User {
  updatedAt: string
  version: number
}

export interface AnalyticsSnapshot {
  sampledAt: string
  windowSeconds: number
  values: Record<string, number | null>
}
