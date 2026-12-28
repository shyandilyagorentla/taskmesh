import { useState } from 'react'
import { Link, Route, Routes } from 'react-router-dom'

import AuthProvider from './auth/AuthProvider'
import AuthPage from './auth/AuthPage'
import { RequireSession, AdminOnly } from './routing/RouteGuards'
import AppShell from './layout/AppShell'
import SystemDashboard from './features/dashboard/SystemDashboard'
import AnalyticsPage from './features/dashboard/AnalyticsPage'
import AccountPage from './features/account/AccountPage'
import ErrorBoundary from './components/ErrorBoundary'
import { PageHeading } from './components/Feedback'
import { readTheme, saveTheme } from './theme/theme'

import './App.css'

function NotFound() {
  return (
    <section className="tm-card">
      <PageHeading
        title="Page not found"
        description="This workspace route does not exist."
      />
      <Link className="tm-link" to="/">
        Return to overview
      </Link>
    </section>
  )
}

export default function App() {
  const [theme, setTheme] = useState(readTheme)

  function toggleTheme() {
    const next = theme === 'dark' ? 'light' : 'dark'

    setTheme(next)
    saveTheme(next)
  }

  return (
    <div className="tm-app" data-theme={theme}>
      <ErrorBoundary>
        <AuthProvider>
          <Routes>
            <Route
              path="/login"
              element={
                <AuthPage
                  key="login"
                  kind="login"
                  theme={theme}
                  toggle={toggleTheme}
                />
              }
            />

            <Route
              path="/register"
              element={
                <AuthPage
                  key="register"
                  kind="register"
                  theme={theme}
                  toggle={toggleTheme}
                />
              }
            />

            <Route element={<RequireSession />}>
              <Route
                element={
                  <AppShell
                    theme={theme}
                    toggle={toggleTheme}
                  />
                }
              >
                <Route
                  index
                  element={<SystemDashboard embedded />}
                />

                <Route path="/account" element={<AccountPage />} />

                <Route element={<AdminOnly />}>
                  <Route
                    path="/analytics"
                    element={<AnalyticsPage />}
                  />
                </Route>

                <Route path="*" element={<NotFound />} />
              </Route>
            </Route>
          </Routes>
        </AuthProvider>
      </ErrorBoundary>
    </div>
  )
}
