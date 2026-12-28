import { useEffect, useMemo, useRef, useState } from 'react'
import { Client } from '@stomp/stompjs'

export type ConnectionStatus =
  'Offline' | 'Connecting' | 'Live' | 'Polling'

type Refresh = (signal: AbortSignal) => Promise<boolean>

export function useLiveRefresh(
  token: string,
  read: Refresh,
  immediate = false,
) {
  const connection = useMemo(
    () => ({ token, read, immediate }),
    [token, read, immediate],
  )

  const [connectionState, setConnectionState] =
    useState<{
      connection: typeof connection
      status: ConnectionStatus
    } | null>(null)

  const status: ConnectionStatus = !token
    ? 'Offline'
    : connectionState?.connection === connection
      ? connectionState.status
      : 'Connecting'

  const [revision, setRevision] = useState(0)

  const manualRefresh = useRef<() => void>(() => {})

  useEffect(() => {
    const { token, read, immediate } = connection

    if (!token) return

    let disposed = false

    const updateStatus = (status: ConnectionStatus) => {
      if (disposed) return

      setConnectionState({
        connection,
        status,
      })
    }
    let inFlight = false
    let pending = false

    let timer: ReturnType<typeof setTimeout> | undefined

    const controller = new AbortController()

    const requestRefresh = () => {
      if (disposed) return

      pending = true

      if (inFlight || timer !== undefined) return

      timer = setTimeout(() => {
        timer = undefined
        void run()
      }, 250)
    }

    async function run() {
      if (disposed || inFlight || !pending) return

      pending = false
      inFlight = true

      try {
        const success = await read(controller.signal)

        if (success && !disposed) {
          setRevision(previous => previous + 1)
        }
      } catch {
        // The next periodic request repairs transient failures.
      } finally {
        inFlight = false

        if (pending && !disposed) {
          requestRefresh()
        }
      }
    }

    manualRefresh.current = requestRefresh

    const protocol =
      window.location.protocol === 'https:' ? 'wss:' : 'ws:'

    const client = new Client({
      brokerURL:
        `${protocol}//${window.location.host}/ws/operations`,

      connectHeaders: {
        Authorization: `Bearer ${token}`,
      },

      reconnectDelay: 5000,
      connectionTimeout: 10000,
      heartbeatIncoming: 0,
      heartbeatOutgoing: 0,
      debug: () => {},
      logRawCommunication: false,
    })

    client.onConnect = () => {
      if (disposed) return

      updateStatus('Live')

      client.subscribe(
        '/topic/operations',
        () => requestRefresh(),
        {
          id: 'operations',
          ack: 'auto',
        },
      )

      requestRefresh()
    }

    client.onWebSocketClose = () => {
      updateStatus('Polling')
    }

    client.onWebSocketError = () => {
      updateStatus('Polling')
    }

    client.onStompError = () => {
      updateStatus('Polling')
    }

    // Always reconcile with the authoritative REST API.
    const polling = setInterval(
      requestRefresh,
      15000,
    )

    client.activate()

    if (immediate) requestRefresh()

    return () => {
      disposed = true

      controller.abort()

      clearInterval(polling)

      if (timer !== undefined) clearTimeout(timer)

      manualRefresh.current = () => {}

      void client.deactivate()
    }
  }, [connection])

  return {
    status,
    revision,
    refresh: () => manualRefresh.current(),
  }
}
