import { defineConfig } from '@playwright/test'
import { resolve } from 'node:path'

const evidence = process.env.TASKMESH_BROWSER_EVIDENCE
const backendPort = process.env.TASKMESH_E2E_BACKEND_PORT

if (!evidence || !backendPort || backendPort === '8093') {
  throw new Error(
    'Use scripts/run-browser-tests.py to start the isolated environment',
  )
}

export default defineConfig({
  testDir: './browser',

  fullyParallel: false,
  workers: 1,
  retries: 0,
  forbidOnly: true,

  timeout: 90000,

  expect: {
    timeout: 15000,
  },

  outputDir: resolve(evidence, 'results'),

  reporter: [
    ['list'],
    ['json', {
      outputFile: resolve(evidence, 'browser-tests.json'),
    }],
    ['html', {
      outputFolder: resolve(evidence, 'html'),
      open: 'never',
    }],
  ],

  use: {
    baseURL: 'http://127.0.0.1:5183',
    browserName: 'chromium',
    headless: true,
    viewport: { width: 1440, height: 900 },

    screenshot: 'only-on-failure',

    // Avoid persisting authenticated network traces.
    trace: 'off',
    video: 'off',
    serviceWorkers: 'block',
  },

  webServer: {
    command: 'npm run dev',
    url: 'http://127.0.0.1:5183/login',

    reuseExistingServer: false,
    timeout: 60000,

    env: {
      TASKMESH_E2E_BACKEND_PORT: backendPort,
    },
  },
})
