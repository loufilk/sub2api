import { expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia } from 'pinia'
import { createI18n } from 'vue-i18n'
import qualityOps from '@/i18n/locales/zh/qualityOps'
import { getOutputQuality } from '@/api/admin/outputQuality'
import OutputQuality from '../OutputQuality.vue'

vi.mock('@/api/admin/outputQuality', () => ({ getOutputQuality: vi.fn() }))
it('按需读取，区分查询失败、样本不足和不匹配，按模型及账号筛选', async () => {
  const api = vi.mocked(getOutputQuality)
  api.mockRejectedValueOnce(new Error('private detail'))
  const row = { account_id: 1, model: 'alpha', samples: 40, p50: 24, baseline: 80, drop: 70,
    mismatches: 0, duration_ms: 50, base_duration_ms: 100, state: 'insufficient', severity: 'none' } as const
  api.mockResolvedValueOnce({ start: '2026-01-01T00:00:00Z', end: '2026-01-01T02:00:00Z', rows: [
    row, { ...row, model: 'beta', account_id: 2, state: 'mismatch', severity: 'red', mismatches: 1, samples: 100, drop: 34.96, statistical_state: 'normal', statistical_severity: 'none' }
  ] })
  const i18n = createI18n({ legacy: false, locale: 'zh', missingWarn: false, fallbackWarn: false, messages: { zh: { qualityOps } } })
  const w = mount(OutputQuality, { props: { userId: 7 }, global: { plugins: [createPinia(), i18n] } })
  expect(api).not.toHaveBeenCalled()
  await w.get('[data-testid="output-toggle"]').trigger('click')
  await flushPromises()
  expect(w.get('[role="alert"]').text()).toContain('查询失败')
  expect(w.text()).not.toContain('private detail')
  await w.get('[data-testid="output-refresh"]').trigger('click')
  await flushPromises()
  expect(w.get('tbody').text()).toContain('样本不足')
  expect(w.get('tbody').text()).toContain('不匹配')
  expect(w.get('tbody').text()).toContain('正常')
  expect(w.get('tbody').text()).toContain('34.96%')
  await w.get('input[type="search"]').setValue('alpha')
  expect(w.get('tbody').text()).not.toContain('beta')
  await w.get('input[type="search"]').setValue('')
  await w.get('input[inputmode="numeric"]').setValue('2')
  expect(w.get('tbody').text()).not.toContain('alpha')
  expect(w.get('tbody').text()).toContain('beta')
})
