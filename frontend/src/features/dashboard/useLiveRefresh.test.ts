import { act, renderHook } from '@testing-library/react'
import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'

const broker = vi.hoisted(() => ({
  activate: vi.fn(),
  deactivate: vi.fn().mockResolvedValue(undefined),
  subscribe: vi.fn(),
  instance: null as {
    onConnect?: () => void
    onWebSocketClose?: () => void
    onWebSocketError?: () => void
    onStompError?: () => void
  } | null,
}))

vi.mock('@stomp/stompjs', () => ({
  Client: class {
    onConnect?: () => void
    onWebSocketClose?: () => void
    onWebSocketError?: () => void
    onStompError?: () => void

    activate = broker.activate
    deactivate = broker.deactivate
    subscribe = broker.subscribe

    constructor() {
      broker.instance = this
    }
  },
}))

import { useLiveRefresh } from './useLiveRefresh'

describe('useLiveRefresh', () => {

  beforeEach(() => {
    vi.useFakeTimers()
    vi.clearAllMocks()
    broker.instance = null
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('does not open a socket without authentication', () => {

    const read = vi.fn().mockResolvedValue(true)

    const { result } = renderHook(
      () => useLiveRefresh('', read),
    )

    expect(result.current.status).toBe('Offline')
    expect(broker.activate).not.toHaveBeenCalled()
  })

  it('subscribes and reconciles after connection', async () => {

    const read = vi.fn().mockResolvedValue(true)

    const { result, unmount } = renderHook(
      () => useLiveRefresh('access-token', read),
    )

    expect(broker.activate).toHaveBeenCalledOnce()

    await act(async () => {
      broker.instance?.onConnect?.()
      await vi.advanceTimersByTimeAsync(300)
    })

    expect(result.current.status).toBe('Live')

    expect(broker.subscribe).toHaveBeenCalledWith(
      '/topic/operations',
      expect.any(Function),
      {
        id: 'operations',
        ack: 'auto',
      },
    )

    expect(read).toHaveBeenCalledOnce()

    unmount()

    expect(broker.deactivate).toHaveBeenCalledOnce()
  })

  it('polls the REST API after disconnection', async () => {

    const read = vi.fn().mockResolvedValue(true)

    const { result, unmount } = renderHook(
      () => useLiveRefresh('access-token', read),
    )

    await act(async () => {

      broker.instance?.onWebSocketClose?.()

      await vi.advanceTimersByTimeAsync(15300)
    })

    expect(result.current.status).toBe('Polling')
    expect(read).toHaveBeenCalledOnce()

    unmount()
  })

  it('coalesces repeated refresh requests', async () => {

    const read = vi.fn().mockResolvedValue(true)

    const { result, unmount } = renderHook(
      () => useLiveRefresh('access-token', read),
    )

    await act(async () => {

      for (let index = 0; index < 50; index++) {
        result.current.refresh()
      }

      await vi.advanceTimersByTimeAsync(300)
    })

    expect(read).toHaveBeenCalledOnce()

    unmount()
  })

  it('aborts refresh work when the session ends', async () => {

    let signal: AbortSignal | undefined

    const read = vi.fn(
      async (value: AbortSignal) => {
        signal = value
        return true
      },
    )

    const { result, rerender, unmount } = renderHook(
      ({ token }) => useLiveRefresh(token, read),
      {
        initialProps: {
          token: 'access-token',
        },
      },
    )

    await act(async () => {
      result.current.refresh()
      await vi.advanceTimersByTimeAsync(300)
    })

    act(() => {
      broker.instance?.onConnect?.()
    })

    expect(result.current.status).toBe('Live')

    rerender({ token: '' })

    expect(signal?.aborted).toBe(true)
    expect(result.current.status).toBe('Offline')

    rerender({ token: 'access-token' })

    expect(result.current.status).toBe('Connecting')

    unmount()
  })
})
