import { describe, expect, it } from 'vitest'

import {
  toIstInput,
  fromIstInput,
  formatIst,
} from './scheduleTime'

describe('IST scheduling timestamps', () => {
  it('converts an IST time to the correct UTC instant', () => {
    expect(
      fromIstInput('2030-01-01T14:30', 'Start time'),
    ).toBe('2030-01-01T09:00:00.000Z')
  })

  it('handles conversion across the previous UTC date', () => {
    expect(
      fromIstInput('2030-01-01T02:00', 'Start time'),
    ).toBe('2029-12-31T20:30:00.000Z')
  })

  it('handles conversion into the next IST date', () => {
    expect(
      toIstInput('2029-12-31T20:30:00Z'),
    ).toBe('2030-01-01T02:00:00.000')
  })

  it('rejects invalid calendar dates', () => {
    expect(() =>
      fromIstInput('2030-02-30T12:00', 'Start time'),
    ).toThrow('valid IST date and time')
  })

  it('preserves unchanged stored timestamp precision', () => {
    const original = '2030-01-01T09:00:00.123456Z'

    expect(
      fromIstInput(
        toIstInput(original),
        'Start time',
        original,
      ),
    ).toBe(original)
  })

  it('displays schedule timestamps explicitly in IST', () => {
    expect(
      formatIst('2030-01-01T09:00:00Z'),
    ).toMatch(/2:30:00.*IST/i)

    expect(formatIst(null)).toBe('—')
  })
})
