import type { WorkerState } from './operationsTypes'

export function validWorkerId(value: string | undefined) {
  return Boolean(
    value && /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/.test(value),
  )
}

export function canDrain(worker: WorkerState) {
  return worker.status === 'ONLINE' || worker.status === 'BUSY'
}

export function utilization(active: number, capacity: number) {
  if (
    !Number.isFinite(active) ||
    !Number.isFinite(capacity) ||
    active < 0 ||
    capacity <= 0
  ) {
    return null
  }

  return Math.round((active / capacity) * 1000) / 10
}

export function drainBody(worker: WorkerState) {
  return {
    expectedInstanceId: worker.instanceId,
    expectedVersion: worker.version,
  }
}
