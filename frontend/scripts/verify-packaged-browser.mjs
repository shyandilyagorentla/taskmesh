import { randomBytes as createHandshakeNonce } from "node:crypto";
import assert from 'node:assert/strict'
import { chromium } from 'playwright'

const chunks = []

for await (const chunk of process.stdin) {
  chunks.push(chunk)
}

const input = JSON.parse(
  Buffer.concat(chunks).toString('utf8')
)

const base = new URL(input.baseUrl)

assert.equal(base.protocol, 'http:')
assert.equal(base.hostname, '127.0.0.1')
assert.equal(base.port, '4183')

const browser = await chromium.launch({
  headless: true,
})

const result = {
  packagedFrontendLoaded: false,
  realBrowserAuthentication: false,
  sessionRestoration: false,
  mobileLoginLayout: false,
  authenticatedWebSocket: false,
  operationsSubscription: false,
  operationNotificationReceived: false,
  foreignOriginRejected: false,
  signOutVerified: false,
}

try {

  const context = await browser.newContext({
    viewport: {
      width: 1440,
      height: 900,
    },
    serviceWorkers: 'block',
  })

  const page = await context.newPage()

  const failures = []

  page.on('pageerror', error => {
    failures.push(error.name)
  })

  await page.goto(
    new URL('/jobs', base).toString(),
    { waitUntil: 'domcontentloaded' }
  )

  await page.getByRole('heading', {
    name: 'Welcome back',
  }).waitFor({
    state: 'visible',
    timeout: 20000,
  })

  result.packagedFrontendLoaded = true

  await page.setViewportSize({
    width: 390,
    height: 844,
  })

  await page.getByLabel(
    'Email address'
  ).waitFor({ state: 'visible' })

  await page.getByRole('button', {
    name: 'Sign in',
    exact: true,
  }).waitFor({ state: 'visible' })

  const overflow = await page.evaluate(() => {

    return document.documentElement.scrollWidth
      > window.innerWidth + 2

  })

  assert.equal(
    overflow,
    false,
    'Mobile login page has horizontal overflow'
  )

  result.mobileLoginLayout = true

  await page.setViewportSize({
    width: 1440,
    height: 900,
  })

  await page.getByLabel(
    'Email address'
  ).fill(input.email)

  await page.getByLabel(
    'Password',
    { exact: true }
  ).fill(input.password)

  const pendingLogin = page.waitForResponse(
    response =>
      new URL(response.url()).pathname
        === '/api/auth/login'
      && response.request().method() === 'POST'
  )

  await page.getByRole('button', {
    name: 'Sign in',
    exact: true,
  }).click()

  const response = await pendingLogin

  assert.equal(response.status(), 200)

  await page.getByRole('button', {
    name: 'Sign out',
    exact: true,
  }).waitFor({
    state: 'visible',
    timeout: 20000,
  })

  assert.equal(
    new URL(page.url()).pathname,
    '/jobs'
  )

  result.realBrowserAuthentication = true

  await page.reload({
    waitUntil: 'domcontentloaded',
  })

  await page.getByRole('button', {
    name: 'Sign out',
    exact: true,
  }).waitFor({
    state: 'visible',
    timeout: 20000,
  })

  result.sessionRestoration = true

  const realtime = await page.evaluate(async () => {

    const session = JSON.parse(
      sessionStorage.getItem('taskmesh.session') || 'null'
    )

    if (!session?.accessToken) {

      throw new Error('Authenticated browser session missing')
    }

    const endpoint = new URL(
      '/ws/operations',
      window.location.href
    )

    endpoint.protocol = 'ws:'

    const NL = String.fromCharCode(10)
    const END = String.fromCharCode(0)

    return await new Promise((resolve, reject) => {

      const socket = new WebSocket(
        endpoint.toString(),
        ['v12.stomp']
      )

      let connected = false
      let subscribed = false
      let settled = false

      const finish = (error, value) => {

        if (settled) return

        settled = true

        clearTimeout(timer)

        socket.close()

        if (error) reject(error)
        else resolve(value)
      }

      const timer = setTimeout(() => {

        finish(
          new Error('Operations notification timeout')
        )

      }, 30000)

      const send = lines => {

        socket.send(
          lines.join(NL) + NL + NL + END
        )
      }

      socket.onopen = () => {

        send([
          'CONNECT',
          'accept-version:1.2',
          'host:127.0.0.1',
          'heart-beat:0,0',
          'Authorization:Bearer ' + session.accessToken,
        ])
      }

      socket.onmessage = event => {

        const frames = String(event.data)
          .split(END)
          .map(value => value.trim())
          .filter(Boolean)

        for (const frame of frames) {

          const lines = frame.split(NL)

          if (lines[0] === 'ERROR') {

            finish(
              new Error('STOMP authorization or protocol error')
            )

            return
          }

          if (lines[0] === 'CONNECTED') {

            connected = true

            send([
              'SUBSCRIBE',
              'id:operations',
              'destination:/topic/operations',
              'ack:auto',
            ])

            subscribed = true
          }

          if (lines[0] === 'MESSAGE') {

            const valid =
              connected
              && subscribed
              && lines.includes('subscription:operations')
              && lines.includes('destination:/topic/operations')

            if (!valid) {

              finish(
                new Error('Unexpected operations message')
              )

              return
            }

            finish(null, {
              connected,
              subscribed,
              notificationReceived: true,
            })

            return
          }
        }
      }

      socket.onerror = () => {

        finish(
          new Error('Packaged WebSocket connection failed')
        )
      }

      socket.onclose = () => {

        if (!settled) {

          finish(
            new Error('WebSocket closed before notification')
          )
        }
      }
    })
  })

  assert.equal(realtime.connected, true)
  assert.equal(realtime.subscribed, true)
  assert.equal(realtime.notificationReceived, true)

  result.authenticatedWebSocket = true
  result.operationsSubscription = true
  result.operationNotificationReceived = true

  const foreign = await context.request.get(
    new URL('/ws/operations', base).toString(),
    {
      headers: {
        Origin: 'https://untrusted.example.test',
        Upgrade: 'websocket',
        Connection: 'Upgrade',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': createHandshakeNonce(16).toString("base64"),
      },
      maxRedirects: 0,
      timeout: 10000,
    }
  )

  assert.equal(
    foreign.status(),
    403,
    'Untrusted WebSocket origin must be rejected'
  )

  result.foreignOriginRejected = true

  await page.getByRole('button', {
    name: 'Sign out',
    exact: true,
  }).click()

  await page.getByRole('heading', {
    name: 'Welcome back',
  }).waitFor({
    state: 'visible',
    timeout: 20000,
  })

  assert.equal(
    await page.evaluate(
      () => sessionStorage.getItem('taskmesh.session')
    ),
    null
  )

  result.signOutVerified = true

  assert.deepEqual(
    failures,
    [],
    'Unexpected browser JavaScript errors'
  )

  result.browserJavaScriptErrors = failures.length

  await context.close()

  console.log(JSON.stringify(result))

} finally {

  await browser.close()
}
