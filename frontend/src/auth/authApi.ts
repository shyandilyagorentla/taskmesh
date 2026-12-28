import { apiClient } from '../api/client'
import type { LoginResponse, User } from './authTypes'

export function bearer(accessToken: string) {
  return {
    headers: {
      Authorization: `Bearer ${accessToken}`,
    },
  }
}

export async function loginRequest(
  email: string,
  password: string,
): Promise<LoginResponse> {
  const result = await apiClient.post<LoginResponse>(
    '/auth/login',
    { email: email.trim().toLowerCase(), password },
  )

  return result.data
}

export async function registerRequest(
  fullName: string,
  email: string,
  password: string,
): Promise<User> {
  const result = await apiClient.post<User>(
    '/auth/register',
    {
      fullName: fullName.trim(),
      email: email.trim().toLowerCase(),
      password,
    },
  )

  return result.data
}

export async function currentUser(
  token: string,
  signal: AbortSignal,
): Promise<User> {
  const result = await apiClient.get<User>(
    '/users/me',
    {
      ...bearer(token),
      signal,
    },
  )

  return result.data
}
