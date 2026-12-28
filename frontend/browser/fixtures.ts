import { expect } from '@playwright/test'
import type { Page, Response } from '@playwright/test'

export type TestRole = 'ADMIN' | 'OPERATOR' | 'VIEWER'

export interface JobRecord {
  id: number
  name: string
  status: string
  version: number
}

export interface ExecutionRecord {
  executionId: string
  status: string
  version: number
}

export interface ScheduleRecord {
  id: number
  status: string
  scheduleType: string
  version: number
}

export function password() {
  const value = process.env.TASKMESH_BROWSER_PASSWORD

  if (!value) {
    throw new Error('Disposable browser credentials unavailable')
  }

  return value
}

export function email(role: TestRole) {
  return `${role.toLowerCase()}@taskmesh-browser.test`
}

export async function login(
  page: Page,
  role: TestRole = 'ADMIN',
  destination = '/jobs',
) {
  await page.goto(destination)

  await expect(
    page.getByRole('heading', { name: 'Welcome back' }),
  ).toBeVisible()

  await page.getByLabel('Email address').fill(email(role))
  await page.getByLabel('Password', { exact: true }).fill(password())

  const response = page.waitForResponse(
    item => new URL(item.url()).pathname === '/api/auth/login'
      && item.request().method() === 'POST',
  )

  await page.getByRole('button', { name: 'Sign in', exact: true }).click()

  expect((await response).status()).toBe(200)

  await expect(
    page.getByRole('button', { name: 'Sign out', exact: true }),
  ).toBeVisible()

  expect(new URL(page.url()).pathname).toBe(destination)
}

export async function token(page: Page) {
  const value = await page.evaluate(() => {
    const stored = sessionStorage.getItem('taskmesh.session')

    return stored ? JSON.parse(stored).accessToken as string : null
  })

  if (!value) {
    throw new Error('No authenticated browser session')
  }

  return value
}

export async function api<T>(
  page: Page,
  path: string,
  method = 'GET',
  data?: unknown,
): Promise<T> {
  const result = await page.request.fetch(`/api${path}`, {
    method,
    data,
    headers: {
      Authorization: `Bearer ${await token(page)}`,
    },
  })

  expect(
    result.ok(),
    `${method} ${path}: HTTP ${result.status()}`,
  ).toBeTruthy()

  return await result.json() as T
}

export async function mutation<T>(
  page: Page,
  path: string,
  method: string,
  action: () => Promise<void>,
): Promise<T> {
  const pending = page.waitForResponse(
    response =>
      new URL(response.url()).pathname === `/api${path}`
      && response.request().method() === method,
  )

  await action()

  const response: Response = await pending

  expect(
    response.ok(),
    `${method} ${path}: HTTP ${response.status()}`,
  ).toBeTruthy()

  return await response.json() as T
}

export function confirmNext(page: Page) {
  page.once('dialog', dialog => dialog.accept())
}

export async function seedJob(
  page: Page,
  name: string,
  failureMode = 'NONE',
): Promise<JobRecord> {
  const job = await api<JobRecord>(
    page, '/jobs', 'POST',
    {
      name,
      description: 'Disposable browser test fixture',
      jobType: 'SIMULATION',
      priority: 'NORMAL',
      payload: { durationMs: 50, failureMode },
      timeoutSeconds: 30,
      maxRetries: 0,
      retryDelaySeconds: 1,
      retryStrategy: 'FIXED',
      retryMaxDelaySeconds: 3600,
      retryJitterPercent: 0,
    },
  )

  return api<JobRecord>(
    page,
    `/jobs/${job.id}/activate`,
    'POST',
    { expectedVersion: job.version },
  )
}

export async function waitForExecution(
  page: Page,
  executionId: string,
  status: string,
) {
  await expect.poll(
    async () => (
      await api<ExecutionRecord>(
        page, `/executions/${executionId}`,
      )
    ).status,
    {
      timeout: 45000,
      intervals: [250, 500, 1000],
    },
  ).toBe(status)
}
