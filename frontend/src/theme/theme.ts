export type Theme = 'light' | 'dark'

export const THEME_KEY = 'taskmesh.theme'

export function readTheme(): Theme {
  try {
    const stored = localStorage.getItem(THEME_KEY)

    if (stored === 'light' || stored === 'dark') {
      return stored
    }
  } catch {
    // Use the default when storage is unavailable.
  }

  return 'dark'
}

export function saveTheme(theme: Theme) {
  try {
    localStorage.setItem(THEME_KEY, theme)
  } catch {
    // The current theme still works without persistence.
  }
}
