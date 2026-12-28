import { useState } from 'react'
import { Link, Route, Routes } from 'react-router-dom'

import AuthProvider from './auth/AuthProvider'
import AuthPage from './auth/AuthPage'
import { RequireSession, AdminOnly } from './routing/RouteGuards'
import AppShell from './layout/AppShell'
import SystemDashboard from './features/dashboard/SystemDashboard'
import AnalyticsPage from './features/dashboard/AnalyticsPage'
import AccountPage from './features/account/AccountPage'
import JobsPage, { CreateJobPage } from './features/workspace/JobsPage'
import JobPage from './features/workspace/JobPage'
import { ExecutionPage } from './features/workspace/ExecutionPages'
import WorkflowsPage, { WorkflowPage } from './features/workspace/WorkflowPages'
import WorkersPage, { WorkerPage } from './features/operations/WorkersPage'
import DeadLettersPage, { DeadLetterPageView } from './features/operations/DeadLettersPage'
import AuditPage, { AuditDetailPage } from './features/operations/AuditPages'
import UsersPage, { UserPage } from './features/operations/UsersPage'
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

                <Route path="/jobs" element={<JobsPage />} />
                <Route path="/jobs/new" element={<CreateJobPage />} />
                <Route path="/jobs/:jobId" element={<JobPage />} />

                <Route path="/jobs/:jobId/executions"
                  element={<JobPage section="executions" />} />

                <Route path="/jobs/:jobId/schedules"
                  element={<JobPage section="schedules" />} />

                <Route path="/jobs/:jobId/dependencies"
                  element={<JobPage section="dependencies" />} />

                <Route path="/executions"
                  element={<JobsPage key="executions" mode="executions" />} />

                <Route path="/executions/:executionId"
                  element={<ExecutionPage />} />

                <Route path="/schedules"
                  element={<JobsPage key="schedules" mode="schedules" />} />

                <Route path="/workflows" element={<WorkflowsPage />} />
                <Route path="/workflows/:workflowId" element={<WorkflowPage />} />

                <Route path="/dead-letters"
                  element={<DeadLettersPage />} />

                <Route path="/dead-letters/:executionId"
                  element={<DeadLetterPageView />} />

                <Route element={<AdminOnly />}>
                  <Route path="/workers" element={<WorkersPage />} />
                  <Route path="/workers/:workerId" element={<WorkerPage />} />
                  <Route path="/audit-logs" element={<AuditPage />} />
                  <Route path="/audit-logs/:auditId" element={<AuditDetailPage />} />
                  <Route path="/users" element={<UsersPage />} />
                  <Route path="/users/:userId" element={<UserPage />} />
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
