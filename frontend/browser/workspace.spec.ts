import { test, expect } from '@playwright/test'
import AxeBuilder from '@axe-core/playwright'

import {
  api,
  confirmNext,
  email,
  login,
  mutation,
  password,
  seedJob,
  token,
  waitForExecution,
} from './fixtures'

import type {
  ExecutionRecord,
  JobRecord,
  ScheduleRecord,
} from './fixtures'

test('registers a viewer and restores an authenticated session', async ({ page }) => {
  await page.goto('/register')

  await page.getByLabel('Full name').fill('Browser Registration')
  await page.getByLabel('Email address').fill('registration@taskmesh-browser.test')

  await page.getByLabel('Password', { exact: true }).fill(password())
  await page.getByLabel('Confirm password').fill(password())

  const account = await mutation<{ role: string }>(
    page, '/auth/register', 'POST',
    () => page.getByRole('button', { name: 'Create account' }).click(),
  )

  expect(account.role).toBe('VIEWER')

  await expect(page).toHaveURL(/\/login$/)

  await page.getByLabel('Email address')
    .fill('registration@taskmesh-browser.test')

  await page.getByLabel('Password', { exact: true }).fill(password())

  await page.getByRole('button', { name: 'Sign in', exact: true }).click()

  await expect(
    page.getByRole('button', { name: 'Sign out' }),
  ).toBeVisible()

  await page.goto('/account')

  await expect(
    page.getByRole('heading', { name: 'My account' }),
  ).toBeVisible()

  await page.reload()

  await expect(
    page.getByRole('heading', { name: 'My account' }),
  ).toBeVisible()

  await expect(
    page.getByText('registration@taskmesh-browser.test', { exact: true }),
  ).toBeVisible()

  await page.getByRole('button', { name: 'Sign out' }).click()

  await expect(page).toHaveURL(/\/login$/)

  expect(await page.evaluate(
    () => sessionStorage.getItem('taskmesh.session'),
  )).toBeNull()
})

test('enforces viewer permissions in browser routes and backend APIs', async ({ page }) => {
  await login(page, 'VIEWER')

  await expect(
    page.getByRole('link', { name: 'Create job' }),
  ).toHaveCount(0)

  await expect(
    page.getByRole('link', { name: 'Workers', exact: true }),
  ).toHaveCount(0)

  const denied = await page.request.get('/api/admin/workers', {
    headers: {
      Authorization: `Bearer ${await token(page)}`,
    },
  })

  expect(denied.status()).toBe(403)

  await page.goto('/workers')

  await expect(
    page.getByRole('heading', { name: 'Access denied' }),
  ).toBeVisible()
})

test('allows operators to manage their own jobs and protects ownership', async ({ page }) => {
  await login(page, 'ADMIN')

  const privateJob = await seedJob(page, 'Browser administrator-owned job')

  await page.getByRole('button', { name: 'Sign out' }).click()

  await login(page, 'OPERATOR')

  const owned = await seedJob(page, 'Browser operator-owned job')

  await page.goto(`/jobs/${owned.id}`)

  await expect(
    page.getByRole('heading', { name: owned.name }),
  ).toBeVisible()

  const foreign = await page.request.get(`/api/jobs/${privateJob.id}`, {
    headers: {
      Authorization: `Bearer ${await token(page)}`,
    },
  })

  expect(foreign.status()).toBe(404)
})

test('supports mobile navigation and persistent light and dark themes', async ({ page }) => {
  await login(page)

  await page.setViewportSize({ width: 390, height: 844 })

  await page.getByRole('button', {
    name: 'Switch to light theme',
  }).click()

  await expect(page.locator('.tm-app'))
    .toHaveAttribute('data-theme', 'light')

  await page.getByRole('button', {
    name: 'Toggle navigation',
  }).click()

  await page.getByRole('link', {
    name: 'Account', exact: true,
  }).click()

  await expect(
    page.getByRole('heading', { name: 'My account' }),
  ).toBeVisible()

  await page.reload()

  await expect(page.locator('.tm-app'))
    .toHaveAttribute('data-theme', 'light')

  await page.getByRole('button', {
    name: 'Switch to dark theme',
  }).click()

  await expect(page.locator('.tm-app'))
    .toHaveAttribute('data-theme', 'dark')

  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > window.innerWidth,
  )

  expect(overflow).toBe(false)
})

test('creates edits and transitions a job through its lifecycle', async ({ page }) => {
  await login(page)

  await page.getByRole('link', { name: 'Create job' }).click()

  await page.getByLabel('Job name').fill('Browser lifecycle job')

  const job = await mutation<JobRecord>(
    page, '/jobs', 'POST',
    () => page.getByRole('button', { name: 'Create job' }).click(),
  )

  expect(job.status).toBe('DRAFT')

  await expect(page).toHaveURL(new RegExp(`/jobs/${job.id}$`))

  await page.getByRole('button', { name: 'Edit job' }).click()

  await page.getByLabel('Job name').fill('Browser edited lifecycle job')

  const updated = await mutation<JobRecord>(
    page, `/jobs/${job.id}`, 'PUT',
    () => page.getByRole('button', { name: 'Save changes' }).click(),
  )

  expect(updated.name).toBe('Browser edited lifecycle job')

  for (const [action, status] of [
    ['Activate', 'ACTIVE'],
    ['Pause', 'PAUSED'],
    ['Resume', 'ACTIVE'],
    ['Archive', 'ARCHIVED'],
  ]) {
    confirmNext(page)

    const result = await mutation<JobRecord>(
      page,
      `/jobs/${job.id}/${action.toLowerCase()}`,
      'POST',
      () => page.getByRole('button', { name: action, exact: true }).click(),
    )

    expect(result.status).toBe(status)
  }
})

test('triggers an actual local execution and displays persisted logs', async ({ page }) => {
  await login(page)

  const job = await seedJob(page, 'Browser execution success')

  await page.goto(`/jobs/${job.id}/executions`)

  confirmNext(page)

  const execution = await mutation<ExecutionRecord>(
    page, `/jobs/${job.id}/executions`, 'POST',
    () => page.getByRole('button', { name: 'Trigger execution' }).click(),
  )

  await waitForExecution(
    page, execution.executionId, 'SUCCEEDED',
  )

  await page.goto(`/executions/${execution.executionId}`)

  await expect(
    page.getByText('SUCCEEDED', { exact: true }),
  ).toBeVisible()

  await expect(
    page.getByRole('heading', { name: 'Structured execution logs' }),
  ).toBeVisible()

  await expect(page.locator('.tm-log').first()).toBeVisible()

  const logs = await api<{ content: unknown[] }>(
    page,
    `/executions/${execution.executionId}/logs?page=0&size=50`,
  )

  expect(logs.content.length).toBeGreaterThan(0)
})

for (const mode of [
  'ONE_TIME',
  'FIXED_RATE',
  'FIXED_DELAY',
  'CRON',
]) {
  test(`creates and controls a ${mode} schedule`, async ({ page }) => {
    await login(page)

    const job = await seedJob(page, `Browser ${mode} schedule`)

    await page.goto(`/jobs/${job.id}/schedules`)

    await page.getByRole('button', { name: 'New schedule' }).click()

    await page.getByLabel('Schedule type').selectOption(mode)

    // Use a minute-aligned timestamp to avoid browser
    // normalization of fractional datetime-local values.
    const start = new Date(
      Math.ceil(
        (Date.now() + 24 * 3600000) / 60000,
      ) * 60000,
    ).toISOString()

    const startIst = new Date(
      Date.parse(start) + 330 * 60 * 1000,
    ).toISOString().slice(0, 16)

    const startInput = page.getByLabel(
      'Start time (IST)',
      { exact: true },
    )

    await startInput.fill(startIst)
    await expect(startInput).toHaveValue(startIst)

    if (mode === 'CRON') {
      await page.getByLabel('Cron expression').fill('0 0 * * * *')
    }

    if (mode === 'FIXED_RATE' || mode === 'FIXED_DELAY') {
      await page.getByLabel('Interval (seconds)').fill('300')
    }

    const schedule = await mutation<
      ScheduleRecord & {
        startAt: string
        timezone: string
      }
    >(
      page, `/jobs/${job.id}/schedules`, 'POST',
      () => page.getByRole('button', { name: 'Create schedule' }).click(),
    )

    expect(schedule.scheduleType).toBe(mode)
    expect(schedule.status).toBe('PAUSED')

    expect(Date.parse(schedule.startAt))
      .toBe(Date.parse(start))

    expect(schedule.timezone)
      .toBe('Asia/Kolkata')

    for (const [action, status] of [
      ['Resume', 'ACTIVE'],
      ['Pause', 'PAUSED'],
      ['Cancel', 'CANCELLED'],
    ]) {
      confirmNext(page)

      const result = await mutation<ScheduleRecord>(
        page,
        `/schedules/${schedule.id}/${action.toLowerCase()}`,
        'POST',
        () => page.getByRole('button', { name: action, exact: true }).click(),
      )

      expect(result.status).toBe(status)
    }
  })
}

test('creates a dependency and completes a real workflow graph', async ({ page }) => {
  await login(page)

  const prerequisite = await seedJob(page, 'Browser workflow prerequisite')
  const target = await seedJob(page, 'Browser workflow target')

  await page.goto(`/jobs/${target.id}/dependencies`)

  await page.getByLabel('Prerequisite job ID')
    .fill(String(prerequisite.id))

  const dependency = await mutation<{
    dependsOnJobId: number
    dependencyType: string
  }>(
    page, '/dependencies', 'POST',
    () => page.getByRole('button', { name: 'Add dependency' }).click(),
  )

  expect(dependency.dependsOnJobId).toBe(prerequisite.id)
  expect(dependency.dependencyType).toBe('ON_SUCCESS')

  await page.goto('/workflows')

  await page.getByLabel('Target job ID').fill(String(target.id))

  const workflow = await mutation<{ workflowId: string }>(
    page, '/workflows', 'POST',
    () => page.getByRole('button', { name: 'Start workflow' }).click(),
  )

  await expect(page).toHaveURL(
    new RegExp(`/workflows/${workflow.workflowId}$`),
  )

  await expect.poll(async () => (
    await api<{ status: string }>(
      page, `/workflows/${workflow.workflowId}`,
    )
  ).status, {
    timeout: 45000,
    intervals: [500, 1000],
  }).toBe('SUCCEEDED')

  await page.reload()

  await expect(
    page.getByRole('heading', { name: 'Execution graph' }),
  ).toBeVisible()

  await expect(page.locator('.tm-graph-node')).toHaveCount(2)

  const graph = await api<{
    nodes: { status: string }[]
    edges: unknown[]
  }>(page, `/workflows/${workflow.workflowId}/graph`)

  expect(graph.edges).toHaveLength(1)
  expect(graph.nodes.every(node => node.status === 'SUCCEEDED')).toBe(true)
})

test('loads a registered worker and performs a version-aware drain', async ({ page }) => {
  await login(page, 'ADMIN', '/workers')

  await expect(
    page.getByRole('link', { name: 'Browser test worker' }),
  ).toBeVisible()

  await page.getByRole('link', {
    name: 'Browser test worker',
  }).click()

  await expect(
    page.getByRole('heading', { name: 'Worker details' }),
  ).toBeVisible()

  confirmNext(page)

  const result = await mutation<{ status: string }>(
    page, '/admin/workers/browser-worker/drain', 'POST',
    () => page.getByRole('button', { name: 'Drain worker' }).click(),
  )

  expect(result.status).toBe('DRAINING')

  await expect(
    page.getByText('DRAINING', { exact: true }),
  ).toBeVisible()
})

test('inspects a genuine dead letter and replays the terminal execution', async ({ page }) => {
  await login(page)

  const job = await seedJob(
    page, 'Browser permanent failure', 'PERMANENT',
  )

  const execution = await api<ExecutionRecord>(
    page, `/jobs/${job.id}/executions`, 'POST',
  )

  await waitForExecution(
    page, execution.executionId, 'DEAD_LETTER',
  )

  await page.goto(`/dead-letters/${execution.executionId}`)

  await expect(
    page.getByRole('heading', { name: 'Dead-letter details' }),
  ).toBeVisible()

  await expect(
    page.getByText(/PERMANENT_FAILURE:/),
  ).toBeVisible()

  confirmNext(page)

  const replay = await mutation<{
    replayExecutionId: string
  }>(
    page,
    `/dead-letters/${execution.executionId}/replay`,
    'POST',
    () => page.getByRole('button', { name: 'Replay execution' }).click(),
  )

  expect(replay.replayExecutionId).not.toBe(execution.executionId)

  await expect(
    page.getByRole('link', { name: replay.replayExecutionId }),
  ).toBeVisible()
})

test('updates account access and inspects real audit records', async ({ page }) => {
  await login(page, 'ADMIN', '/users')

  await page.getByRole('link', {
    name: 'Browser Managed User',
    exact: true,
  }).click()

  const userId = Number(new URL(page.url()).pathname.split('/').at(-1))

  expect(userId).toBeGreaterThan(0)

  await page.getByLabel('New role').selectOption('OPERATOR')

  confirmNext(page)

  const updated = await mutation<{ role: string }>(
    page, `/admin/users/${userId}/access`, 'PUT',
    () => page.getByRole('button', { name: 'Save account access' }).click(),
  )

  expect(updated.role).toBe('OPERATOR')

  await page.goto('/audit-logs')

  await expect(page.locator('.tm-table tbody tr').first()).toBeVisible()

  await page.locator('.tm-table tbody tr').first()
    .getByRole('link').click()

  await expect(
    page.getByRole('heading', { name: 'Audit event' }),
  ).toBeVisible()

  await expect(
    page.getByRole('heading', { name: 'Metadata', exact: true }),
  ).toBeVisible()
})

test('recovers from an interrupted WebSocket connection', async ({ page }) => {
  let attempts = 0

  await page.routeWebSocket('**/ws/operations', socket => {
    attempts++

    if (attempts === 1) {
      socket.close({
        code: 1011,
        reason: 'Controlled browser test interruption',
      })

      return
    }

    socket.connectToServer()
  })

  await login(page, 'ADMIN', '/analytics')

  await expect(
    page.getByLabel('Realtime connection status'),
  ).toHaveText('Realtime connection: Live', {
    timeout: 30000,
  })

  expect(attempts).toBeGreaterThanOrEqual(2)

  await expect(
    page.getByRole('heading', { name: 'Control plane summary' }),
  ).toBeVisible()
})

test('checks accessible login controls and recovers from a failed API read', async ({ page }) => {
  await page.goto('/login')

  const accessibility = await new AxeBuilder({ page })
    .withRules([
      'document-title',
      'html-has-lang',
      'label',
      'button-name',
      'aria-valid-attr-value',
    ])
    .analyze()

  expect(accessibility.violations.map(item => item.id))
    .toEqual([])

  await page.getByLabel('Email address').focus()

  await expect(page.getByLabel('Email address')).toBeFocused()

  await page.getByLabel('Email address').fill(email('ADMIN'))
  await page.getByLabel('Password', { exact: true }).fill(password())

  await page.getByRole('button', { name: 'Sign in', exact: true }).click()

  await expect(
    page.getByRole('button', { name: 'Sign out' }),
  ).toBeVisible()

  await page.route('**/api/jobs?*', route => route.abort())

  await page.goto('/jobs')

  await expect(page.getByRole('alert')).toBeVisible()

  await page.unroute('**/api/jobs?*')

  await page.getByRole('button', { name: 'Try again' }).click()

  await expect(page.locator('.tm-table')).toBeVisible()

  await expect(page.getByRole('alert')).toHaveCount(0)
})
