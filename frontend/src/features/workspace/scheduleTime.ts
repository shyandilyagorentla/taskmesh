import { InputError } from './workspaceApi'

const IST_OFFSET_MS = 330 * 60 * 1000

export function toIstInput(value: string): string {
  const timestamp = Date.parse(value)

  if (!Number.isFinite(timestamp)) {
    throw new InputError('Invalid stored schedule timestamp.')
  }

  return new Date(timestamp + IST_OFFSET_MS)
    .toISOString()
    .slice(0, -1)
}

export function fromIstInput(
  value: string,
  label: string,
  original?: string | null,
): string {
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/
    .exec(value)

  if (!match) {
    throw new InputError(
      `${label} must be a valid IST date and time.`,
    )
  }

  const normalized =
    match[1] + ':' +
    (match[2] ?? '00') + '.' +
    (match[3] ?? '').padEnd(3, '0')

  const localAsUtc = Date.parse(normalized + 'Z')

  if (
    !Number.isFinite(localAsUtc) ||
    new Date(localAsUtc).toISOString() !== normalized + 'Z'
  ) {
    throw new InputError(
      `${label} must be a valid IST date and time.`,
    )
  }

  const timestamp = localAsUtc - IST_OFFSET_MS

  // Preserve the original precision when the user has
  // not changed an existing schedule timestamp.
  if (original && Date.parse(original) === timestamp) {
    return original
  }

  return new Date(timestamp).toISOString()
}

export function formatIst(
  value: string | null | undefined,
): string {
  if (!value) return '—'

  const date = new Date(value)

  if (!Number.isFinite(date.getTime())) {
    return 'Unavailable'
  }

  return new Intl.DateTimeFormat('en-IN', {
    timeZone: 'Asia/Kolkata',
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
    second: '2-digit',
    hour12: true,
  }).format(date) + ' IST'
}
