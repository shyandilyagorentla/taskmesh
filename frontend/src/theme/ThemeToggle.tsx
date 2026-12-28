import { Moon, Sun } from 'lucide-react'
import type { Theme } from './theme'

export default function ThemeToggle({
  theme,
  toggle,
}: {
  theme: Theme
  toggle: () => void
}) {
  const next = theme === 'dark' ? 'light' : 'dark'
  const Icon = theme === 'dark' ? Sun : Moon

  return (
    <button
      type="button"
      className="tm-icon-button"
      aria-label={`Switch to ${next} theme`}
      title={`Switch to ${next} theme`}
      onClick={toggle}
    >
      <Icon size={19} aria-hidden="true" />
    </button>
  )
}
