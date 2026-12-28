import { useCallback, useEffect, useState } from 'react'
import type { ReactNode } from 'react'

import { AuthContext } from './AuthContext'
import { loginRequest, currentUser } from './authApi'
import {
  readCredential,
  saveCredential,
  removeCredential,
} from './sessionStorage'

import { validUser } from './authTypes'
import type { AuthState, Session } from './authTypes'
import { apiClient } from '../api/client'
import { apiStatus } from '../api/errors'
import axios from 'axios'

function initialState(): AuthState {
  const credential = readCredential()

  return credential
    ? { status: 'checking', credential }
    : { status: 'anonymous' }
}

export default function AuthProvider({
  children,
}: {
  children: ReactNode
}) {
  const [state, setState] = useState<AuthState>(initialState)

  const signOut = useCallback((message?: string) => {
    removeCredential()
    setState({ status: 'anonymous', message })
  }, [])

  const establish = useCallback((session: Session) => {
    saveCredential(session)
    setState({ status: 'authenticated', session })
  }, [])

  const signIn = useCallback(async (
    email: string,
    password: string,
  ) => {
    const response = await loginRequest(email, password)

    if (
      !validUser(response.user) ||
      response.tokenType !== 'Bearer' ||
      typeof response.accessToken !== 'string' ||
      !response.accessToken ||
      response.accessToken.length > 4096 ||
      !Number.isFinite(response.expiresIn) ||
      response.expiresIn <= 0
    ) {
      throw new Error('Invalid authentication response')
    }

    establish({
      accessToken: response.accessToken,
      expiresAt: Date.now() + response.expiresIn * 1000,
      user: response.user,
    })
  }, [establish])

  // Restore a session only after server-side validation.
  useEffect(() => {
    if (state.status !== 'checking') return

    const controller = new AbortController()
    const credential = state.credential

    void currentUser(
      credential.accessToken,
      controller.signal,
    ).then(
      user => {
        if (controller.signal.aborted) return

        if (
          !validUser(user) ||
          credential.expiresAt <= Date.now()
        ) {
          signOut('Your session is no longer available.')
          return
        }

        establish({ ...credential, user })
      },
      () => {
        if (!controller.signal.aborted) {
          signOut('Your session could not be restored. Sign in again.')
        }
      },
    )

    return () => controller.abort()
  }, [state, establish, signOut])

  const session = state.status === 'authenticated'
    ? state.session
    : null

  // Enforce expiry and periodically revalidate current access.
  useEffect(() => {
    if (!session) return

    const controller = new AbortController()
    let checking = false

    const expire = () =>
      signOut('Your session has expired. Sign in again.')

    let expiryTimer: ReturnType<typeof setTimeout>

    function scheduleExpiry() {
      const remaining = session!.expiresAt - Date.now()

      expiryTimer = setTimeout(() => {
        if (remaining <= 0 || Date.now() >= session!.expiresAt) {
          expire()
        } else {
          scheduleExpiry()
        }
      }, Math.max(0, Math.min(remaining, 2147483647)))
    }

    scheduleExpiry()

    const interval = setInterval(() => {
      if (checking || controller.signal.aborted) return

      checking = true

      void currentUser(
        session.accessToken,
        controller.signal,
      ).then(
        user => {
          if (controller.signal.aborted) return

          if (!validUser(user)) {
            signOut('Your account is no longer available.')
            return
          }

          setState(previous => {
            if (
              previous.status !== 'authenticated' ||
              previous.session.accessToken !== session.accessToken
            ) {
              return previous
            }

            if (
              previous.session.user.role === user.role &&
              previous.session.user.email === user.email &&
              previous.session.user.fullName === user.fullName
            ) {
              return previous
            }

            return {
              status: 'authenticated',
              session: {
                ...previous.session,
                user,
              },
            }
          })
        },
        error => {
          if (controller.signal.aborted) return

          if ([401, 403].includes(apiStatus(error) ?? 0)) {
            signOut('Your account access has changed.')
          }
        },
      ).finally(() => {
        checking = false
      })
    }, 60000)

    // Ignore unrelated public requests and stale-session errors.
    const interceptor = apiClient.interceptors.response.use(
      response => response,
      (error: unknown) => {
        if (
          !controller.signal.aborted &&
          axios.isAxiosError(error) &&
          error.response?.status === 401 &&
          error.config?.headers?.get('Authorization') ===
            `Bearer ${session.accessToken}`
        ) {
          signOut('Your session is no longer valid.')
        }

        return Promise.reject(error)
      },
    )

    return () => {
      controller.abort()
      clearTimeout(expiryTimer)
      clearInterval(interval)
      apiClient.interceptors.response.eject(interceptor)
    }
  }, [session, signOut])

  return (
    <AuthContext.Provider
      value={{ state, signIn, signOut }}
    >
      {children}
    </AuthContext.Provider>
  )
}
