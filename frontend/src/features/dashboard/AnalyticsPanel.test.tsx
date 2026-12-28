import {render,screen} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import {describe,it,expect,vi,beforeEach} from 'vitest'
import AnalyticsPanel from './AnalyticsPanel'
import {apiClient} from '../../api/client'
vi.mock('../../api/client', () => ({apiClient: {get: vi.fn(),post: vi.fn()}}))
describe('AnalyticsPanel', () => {
  beforeEach(() => { vi.resetAllMocks() })
  async function submit() {
    const user = userEvent.setup()
    await user.type(screen.getByLabelText('Administrator email'),'admin@example.test')
    await user.type(screen.getByLabelText('Password'),'test-password')
    await user.click(screen.getByRole('button',{name:'Sign in for analytics'}))
    return user
  }
  it('does not request analytics before authentication', () => {
    render(<AnalyticsPanel/>); expect(apiClient.get).not.toHaveBeenCalled()
  })
  it('uses bearer authorization and clears snapshot on sign out', async () => {
    vi.mocked(apiClient.post).mockResolvedValue({data:{accessToken:'example',user:{role:'ADMIN'}}})
    vi.mocked(apiClient.get).mockResolvedValue({data:{sampledAt:'2026-01-01T00:00:00Z',windowSeconds:3600,values:{queued:7}}})
    render(<AnalyticsPanel/>); const user = await submit()
    expect(await screen.findByText('Execution queue')).toBeInTheDocument()
    expect(apiClient.get).toHaveBeenCalledWith('/admin/analytics',{headers:{Authorization:'Bearer example'}})
    await user.click(screen.getByRole('button',{name:'Sign out of analytics'}))
    expect(screen.queryByText('Execution queue')).not.toBeInTheDocument()
  })
  it('denies non administrators without requesting analytics', async () => {
    vi.mocked(apiClient.post).mockResolvedValue({data:{accessToken:'example',user:{role:'VIEWER'}}})
    render(<AnalyticsPanel/>); await submit(); expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(apiClient.get).not.toHaveBeenCalled()
  })
})
