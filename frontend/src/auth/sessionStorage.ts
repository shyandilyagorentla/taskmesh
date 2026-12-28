import type { Credential } from './authTypes'

export const SESSION_KEY = 'taskmesh.session'

export function readCredential(): Credential | null {
  try {
    const raw = sessionStorage.getItem(SESSION_KEY)

    if (!raw) return null

    const value = JSON.parse(raw) as Partial<Credential>

    if (
      typeof value.accessToken !== 'string' ||
      !value.accessToken.trim() ||
      value.accessToken.length > 4096 ||
      typeof value.expiresAt !== 'number' ||
      !Number.isFinite(value.expiresAt) ||
      value.expiresAt <= Date.now()
    ) {
      removeCredential()
      return null
    }

    return {
      accessToken: value.accessToken,
      expiresAt: value.expiresAt,
    }
  } catch {
    removeCredential()
    return null
  }
}

export function saveCredential(value: Credential) {
  try {
    sessionStorage.setItem(
      SESSION_KEY,
      JSON.stringify({
        accessToken: value.accessToken,
        expiresAt: value.expiresAt,
      }),
    )
  } catch {
    // In-memory authentication remains available.
  }
}

export function removeCredential() {
  try {
    sessionStorage.removeItem(SESSION_KEY)
  } catch {
    // Storage may be unavailable in restricted browsers.
  }
}
