import { describe, expect, it } from 'vitest'
import { render, screen } from '@testing-library/react'
import { KpiCards } from './KpiCards'

describe('KpiCards', () => {
  it('renders formatted values and the risk threshold', () => {
    render(
      <KpiCards
        riskWeek="2026-11-16"
        kpis={{
          totalCommits: 20_496,
          totalChurn: 82_890,
          averageEntropy: 0.944,
          entropyWeeks: 12,
          highRiskFiles: 5,
          riskThreshold: 0.7,
          commitWeeks: 12,
          churnWeeks: 12,
          riskFiles: 10,
        }}
      />,
    )

    expect(screen.getByText('20.496')).toBeInTheDocument()
    expect(screen.getByText('82.890')).toBeInTheDocument()
    expect(screen.getByText('0.944')).toBeInTheDocument()
    expect(screen.getByText('5 tệp')).toBeInTheDocument()
    expect(screen.getByText(/Điểm ≥ 0.70/)).toBeInTheDocument()
  })
})
