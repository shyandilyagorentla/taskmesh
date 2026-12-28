import { createContext, useContext } from 'react'
import type { AuthState } from './authTypes'

export interface AuthContextValue {
  state: AuthState
  signIn: (email: string, password: string) => Promise<void>
  signOut: (message?: string) => void
}

export const AuthContext =
  createContext<AuthContextValue | null>(null)

export function useAuth(): AuthContextValue {
  const value = useContext(AuthContext)

  if (!value) {
    throw new Error('Authentication provider is unavailable')
  }

  return value
}
