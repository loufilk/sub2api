import { flushPromises, mount } from '@vue/test-utils'
import { createI18n } from 'vue-i18n'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { getImageFallbackSettings, updateImageFallbackSettings, type ImageFallbackSettings } from '@/api/admin/settings'
import zh from '@/i18n/locales/zh/admin/imageFallback'
import ImageFallbackPanel from './ImageFallbackSettings.vue'

vi.mock('@/api/admin/settings', () => ({
  getImageFallbackSettings: vi.fn(),
  updateImageFallbackSettings: vi.fn()
}))
const sample: ImageFallbackSettings = {
  configured: true, enabled: true, group_id: 6, account_id: 9, host: 'flow.example',
  status_codes: [400, 429, 502, 503], models: ['gpt-image-2.6-flare', 'gpt-image-2.6-sunburst'],
  routes: ['flare', 'sunburst'].map(name => ({ from: 'gpt-image-2.6-' + name, to: 'gpt-image-2.6-' + name + '-超分' }))
}
const load = vi.mocked(getImageFallbackSettings)
const save = vi.mocked(updateImageFallbackSettings)
const panel = () => mount(ImageFallbackPanel, {
  global: { plugins: [createI18n({ legacy: false, locale: 'zh', messages: { zh: { admin: { settings: { imageFallback: zh } } } } })] }
})
const master = '[data-testid="fallback-master"]'
const button = '[data-testid="fallback-save"]'
const first = '[data-testid="fallback-model-gpt-image-2.6-flare"]'
const code = (n: number) => '[data-testid="fallback-code-' + n + '"]'
describe('image fallback panel', () => {
  beforeEach(() => {
    vi.resetAllMocks()
    load.mockResolvedValue(sample)
    save.mockImplementation(async v => ({ ...sample, ...v }))
  })
  it('saves only allowed switches and leaves model pairs intact', async () => {
    const w = panel()
    await flushPromises()
    expect(w.text()).toContain('flow.example')
    expect(w.findAll('[role="switch"]')).toHaveLength(7)
    expect(w.get(button).attributes()).toHaveProperty('disabled')
    await w.get(code(429)).trigger('click')
    await w.get(first).trigger('click')
    await w.get(button).trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledWith({ group_id: 6, account_id: 9, enabled: true, status_codes: [400, 502, 503], models: ['gpt-image-2.6-sunburst'] })
    expect(w.get(code(429)).attributes('aria-checked')).toBe('false')
    expect(w.get(button).attributes()).toHaveProperty('disabled')
    expect(w.text()).toContain(zh.saved)
  })
  it('rejects empty trigger sets and retains selections when disabled', async () => {
    const w = panel()
    await flushPromises()
    for (const n of sample.status_codes) await w.get(code(n)).trigger('click')
    expect(w.get(button).attributes()).toHaveProperty('disabled')
    expect(w.text()).toContain(zh.choose)
    await w.get(code(502)).trigger('click')
    await w.get(master).trigger('click')
    await w.get(button).trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledWith(expect.objectContaining({ enabled: false, status_codes: [502] }))
    expect(w.get(first).attributes()).toHaveProperty('disabled')
  })
  it('supports retry after read errors and does not lose a failed edit', async () => {
    load.mockRejectedValueOnce(new Error('unavailable'))
    save.mockRejectedValueOnce(new Error('save failed'))
    const w = panel()
    await flushPromises()
    expect(w.find(button).exists()).toBe(false)
    await w.get('[role="alert"] button').trigger('click')
    await flushPromises()
    await w.get(code(400)).trigger('click')
    await w.get(button).trigger('click')
    await flushPromises()
    expect(w.find('[role="alert"]').exists()).toBe(true)
    expect(w.get(code(400)).attributes('aria-checked')).toBe('false')
    await w.get(button).trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledTimes(2)
    expect(w.find('[role="alert"]').exists()).toBe(false)
  })
  it('prevents saves on deployments with no pinned target', async () => {
    load.mockResolvedValueOnce({ ...sample, configured: false, routes: [] })
    const w = panel()
    await flushPromises()
    expect(w.text()).toContain(zh.notConfigured)
    expect(w.find(button).exists()).toBe(false)
  })
})
