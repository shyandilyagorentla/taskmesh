import { describe, expect, it } from 'vitest'

import {
  metricLabel,
  formatMetricValue,
} from './analyticsMetrics'

describe('Analytics metric presentation', () => {
  it('removes redundant hour suffixes', () => {
    expect(metricLabel('completed_hour'))
      .toBe('Completed executions')

    expect(metricLabel('succeeded_hour'))
      .toBe('Successful executions')

    expect(metricLabel('attempt_failed_hour'))
      .toBe('Failed attempts')
  })

  it('uses readable worker labels', () => {
    expect(metricLabel('workers_registered'))
      .toBe('Registered workers')

    expect(metricLabel('eligible_capacity'))
      .toBe('Eligible capacity (durable)')
  })

  it('displays duration units', () => {
    expect(
      formatMetricValue('mean_elapsed_seconds', 14.58),
    ).toBe(
      (14.58).toLocaleString(undefined, {
        maximumFractionDigits: 2,
      }) + ' s',
    )
  })

  it('does not append units to execution counts', () => {
    expect(formatMetricValue('completed_hour', 11))
      .toBe('11')
  })

  it('preserves zero values', () => {
    expect(formatMetricValue('running', 0))
      .toBe('0')
  })

  it('handles unavailable measurements', () => {
    expect(formatMetricValue('queued', null))
      .toBe('—')

    expect(formatMetricValue('queued', undefined))
      .toBe('—')

    expect(formatMetricValue('queued', NaN))
      .toBe('—')
  })

  it('formats unknown future metric names', () => {
    expect(metricLabel('new_metric'))
      .toBe('New metric')
  })
})
