import { useState } from 'react'
import { NavLink, Outlet } from 'react-router-dom'

import {
  Activity,
  CalendarClock,
  ClipboardList,
  Layers3,
  LayoutDashboard,
  LogOut,
  Menu,
  Network,
  Server,
  UserRound,
  Workflow,
} from 'lucide-react'

import { useAuth } from '../auth/AuthContext'
import ThemeToggle from '../theme/ThemeToggle'
import type { Theme } from '../theme/theme'

export default function AppShell({
  theme,
  toggle,
}: {
  theme: Theme
  toggle: () => void
}) {
  const { state, signOut } = useAuth()
  const [menuOpen, setMenuOpen] = useState(false)

  if (state.status !== 'authenticated') return null

  const user = state.session.user
  const admin = user.role === 'ADMIN'

  const navigation = [
    { label: 'Overview', to: '/', icon: LayoutDashboard },
    { label: 'Jobs', to: '/jobs', icon: Layers3 },
    { label: 'Executions', to: '/executions', icon: Activity },
    { label: 'Schedules', to: '/schedules', icon: CalendarClock },
    { label: 'Workflows', to: '/workflows', icon: Workflow },
    ...(admin
      ? [{ label: 'Analytics', to: '/analytics', icon: Activity }]
      : []),
    { label: 'Account', to: '/account', icon: UserRound },
  ]

  const planned = [
    ...(admin
      ? [
          { label: 'Workers', icon: Server },
          { label: 'Audit logs', icon: ClipboardList },
        ]
      : []),
  ]

  return (
    <div className="tm-shell">
      <a href="#workspace-content" className="tm-skip">
        Skip to workspace
      </a>

      <aside
        id="workspace-navigation"
        className={`tm-sidebar ${menuOpen ? 'tm-sidebar-open' : ''}`}
      >
        <div className="tm-brand">
          <span className="tm-logo">
            <Network size={22} aria-hidden="true" />
          </span>

          <div>
            <strong>TaskMesh</strong>
            <small>Control plane</small>
          </div>
        </div>

        <nav aria-label="Workspace navigation">
          <p className="tm-nav-title">Workspace</p>

          {navigation.map(item => {
            const Icon = item.icon

            return (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.to === '/'}
                onClick={() => setMenuOpen(false)}
                className={({ isActive }) =>
                  `tm-nav-link ${isActive ? 'tm-nav-active' : ''}`
                }
              >
                <Icon size={18} aria-hidden="true" />
                {item.label}
              </NavLink>
            )
          })}

          <p className="tm-nav-title">Upcoming modules</p>

          {planned.map(item => {
            const Icon = item.icon

            return (
              <div className="tm-nav-planned" key={item.label}>
                <Icon size={17} aria-hidden="true" />
                <span>{item.label}</span>
                <small>Planned</small>
              </div>
            )
          })}
        </nav>

        <div className="tm-sidebar-footer">
          <span className="tm-role">{user.role}</span>
          <small>Local development</small>
        </div>
      </aside>

      <div className="tm-workspace">
        <header className="tm-header">
          <button
            type="button"
            className="tm-icon-button tm-menu-toggle"
            aria-label="Toggle navigation"
            aria-expanded={menuOpen}
            aria-controls="workspace-navigation"
            onClick={() => setMenuOpen(value => !value)}
          >
            <Menu size={22} />
          </button>

          <div className="tm-header-title">
            <strong>Management workspace</strong>
            <small>Distributed scheduling platform</small>
          </div>

          <div className="tm-header-actions">
            <ThemeToggle theme={theme} toggle={toggle} />

            <div className="tm-profile">
              <span className="tm-avatar">
                {user.fullName.slice(0, 2).toUpperCase()}
              </span>
              <div className="tm-profile-text">
                <strong>{user.fullName}</strong>
                <small>{user.role}</small>
              </div>
            </div>

            <button
              className="tm-icon-button"
              aria-label="Sign out"
              title="Sign out"
              onClick={() => signOut()}
            >
              <LogOut size={19} />
            </button>
          </div>
        </header>

        {menuOpen && (
          <button
            type="button"
            className="tm-mobile-backdrop"
            aria-label="Close navigation"
            onClick={() => setMenuOpen(false)}
          />
        )}

        <div className="tm-content" id="workspace-content" tabIndex={-1}>
          <Outlet />
        </div>
      </div>
    </div>
  )
}
