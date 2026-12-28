export interface OutputQualityRow {
  account_id: number
  model: string
  samples: number
  p50: number
  baseline: number
  drop: number
  duration_ms: number
  base_duration_ms: number
  mismatches: number
  state: 'normal' | 'insufficient' | 'observing' | 'confirmed' | 'holding' | 'mismatch'
  severity: 'red' | 'yellow' | 'none'
  statistical_state?: Exclude<OutputQualityRow['state'], 'mismatch'>
  statistical_severity?: OutputQualityRow['severity']
}

export interface OutputQualityReport {
  start: string
  end: string
  rows: OutputQualityRow[]
}
