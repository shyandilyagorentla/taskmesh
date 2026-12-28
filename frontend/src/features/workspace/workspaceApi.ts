import { apiClient } from '../../api/client'
import { bearer } from '../../auth/authApi'
import type { Role } from '../../auth/authTypes'

export class InputError extends Error {}

export function canWrite(role: Role) {
  return role === 'ADMIN' || role === 'OPERATOR'
}

export function query(
  path: string,
  values: Record<string, string | number | null | undefined>,
) {
  const parameters = new URLSearchParams()

  for (const [key, value] of Object.entries(values)) {
    if (value !== null && value !== undefined && value !== '') {
      parameters.set(key, String(value))
    }
  }

  const suffix = parameters.toString()

  return suffix ? `${path}?${suffix}` : path
}

export function positiveId(value: string | undefined) {
  if (!value || !/^[1-9][0-9]*$/.test(value)) return null

  const result = Number(value)

  return Number.isSafeInteger(result) ? result : null
}

export function isUuid(value: string | undefined) {
  return Boolean(value &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
      .test(value))
}

export function parsePayload(value: string): Record<string, unknown> {
  let parsed: unknown

  try {
    parsed = JSON.parse(value)
  } catch {
    throw new InputError('Payload must contain valid JSON.')
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new InputError('Payload must be a JSON object.')
  }

  if (new TextEncoder().encode(JSON.stringify(parsed)).length > 65536) {
    throw new InputError('Payload exceeds the 64 KiB limit.')
  }

  return parsed as Record<string, unknown>
}

export function integer(
  value: string,
  minimum: number,
  maximum: number,
  label: string,
) {
  const parsed = Number(value)

  if (
    !/^[0-9]+$/.test(value) ||
    !Number.isSafeInteger(parsed) ||
    parsed < minimum ||
    parsed > maximum
  ) {
    throw new InputError(
      `${label} must be an integer between ${minimum} and ${maximum}.`,
    )
  }

  return parsed
}

export function utcInstant(value: string, label: string) {
  if (
    !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$/.test(value) ||
    !Number.isFinite(Date.parse(value))
  ) {
    throw new InputError(`${label} must be a valid UTC ISO timestamp ending in Z.`)
  }

  return value
}

export async function read<T>(
  token: string,
  path: string,
  signal: AbortSignal,
): Promise<T> {
  const response = await apiClient.get<T>(path, {
    ...bearer(token),
    signal,
  })

  return response.data
}

export async function write<T>(
  token: string,
  method: 'post' | 'put',
  path: string,
  body: unknown,
): Promise<T> {
  const response = method === 'post'
    ? await apiClient.post<T>(path, body, bearer(token))
    : await apiClient.put<T>(path, body, bearer(token))

  return response.data
}

export function versionBody(version: number) {
  return { expectedVersion: version }
}
