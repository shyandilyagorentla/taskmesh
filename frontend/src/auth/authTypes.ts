export type Role = 'ADMIN' | 'OPERATOR' | 'VIEWER'

export interface User {
  id: number
  email: string
  fullName: string
  role: Role
  enabled: boolean
  createdAt: string
}

export interface Credential {
  accessToken: string
  expiresAt: number
}

export interface Session extends Credential {
  user: User
}

export interface LoginResponse {
  accessToken: string
  tokenType: string
  expiresIn: number
  user: User
}

export type AuthState =
  | { status: 'checking'; credential: Credential }
  | { status: 'anonymous'; message?: string }
  | { status: 'authenticated'; session: Session }

export function validUser(user: User): boolean {
  return Boolean(
    user &&
    Number.isSafeInteger(user.id) &&
    user.id > 0 &&
    typeof user.email === 'string' &&
    typeof user.fullName === 'string' &&
    user.enabled === true &&
    ['ADMIN', 'OPERATOR', 'VIEWER'].includes(user.role),
  )
}
