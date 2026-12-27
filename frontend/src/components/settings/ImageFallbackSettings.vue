<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import Icon from '@/components/icons/Icon.vue'
import Toggle from '@/components/common/Toggle.vue'
import {
  getImageFallbackSettings, updateImageFallbackSettings,
  type ImageFallbackCode, type ImageFallbackSettings, type ImageFallbackSwitches
} from '@/api/admin/settings'
import { extractApiErrorMessage } from '@/utils/apiError'

const { t } = useI18n()
const label = (key: string) => t('admin.settings.imageFallback.' + key)
const codes: ImageFallbackCode[] = [400, 429, 502, 503]
const saved = ref<ImageFallbackSettings>()
const form = ref<ImageFallbackSwitches>()
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const confirmed = ref(false)
function switches(v: ImageFallbackSwitches): ImageFallbackSwitches {
  return {
    group_id: v.group_id, account_id: v.account_id, enabled: v.enabled,
    status_codes: [...v.status_codes].sort((a, b) => a - b),
    models: [...v.models].sort()
  }
}
const dirty = computed(() => Boolean(saved.value && form.value &&
  JSON.stringify(switches(saved.value)) !== JSON.stringify(switches(form.value))))
const invalid = computed(() => form.value?.enabled &&
  (!form.value.status_codes.length || !form.value.models.length))
function reset() {
  if (saved.value) form.value = switches(saved.value)
  error.value = ''
  confirmed.value = false
}
async function load() {
  if (saving.value || loading.value || dirty.value) return
  loading.value = true
  error.value = ''
  try {
    saved.value = await getImageFallbackSettings()
    reset()
  } catch (e) {
    error.value = extractApiErrorMessage(e, label('error'))
  } finally {
    loading.value = false
  }
}
function pick<T>(values: T[], item: T, on: boolean) {
  if (on && !values.includes(item)) values.push(item)
  if (!on && values.includes(item)) values.splice(values.indexOf(item), 1)
  confirmed.value = false
}
async function save() {
  if (saving.value || loading.value || invalid.value || !dirty.value || !form.value || !saved.value?.configured) return
  saving.value = true
  error.value = ''
  try {
    saved.value = await updateImageFallbackSettings(switches(form.value))
    reset()
    confirmed.value = true
  } catch (e) {
    error.value = extractApiErrorMessage(e, label('saveError'))
  } finally {
    saving.value = false
  }
}
onMounted(load)
</script>

<template>
  <section class="space-y-4" data-testid="image-fallback-panel" :aria-busy="loading || saving">
    <div class="card overflow-hidden">
      <div class="flex items-center justify-between gap-4 p-5 sm:p-6">
        <div class="flex items-start gap-3">
          <div class="hidden h-11 w-11 shrink-0 items-center justify-center rounded-xl bg-primary-50 text-primary-700 dark:bg-primary-900/30 dark:text-primary-300 sm:flex">
            <Icon name="swap" size="lg" />
          </div>
          <div>
            <h2 class="text-lg font-semibold text-gray-900 dark:text-white">
              {{ label('title') }}
            </h2>
            <p class="mt-1 text-sm text-gray-500 dark:text-gray-400">{{ label('subtitle') }}</p>
          </div>
        </div>
        <Toggle v-if="form && saved?.configured" v-model="form.enabled" :disabled="saving || loading"
          :aria-label="label('master')" data-testid="fallback-master" @update:model-value="confirmed = false" />
      </div>
      <div v-if="loading" class="px-6 pb-5 text-sm text-gray-500" role="status">{{ label('loading') }}</div>
      <div v-else-if="saved?.configured" class="flex flex-wrap items-center gap-x-6 gap-y-2 border-t border-gray-100 bg-gray-50/70 px-5 py-3 text-sm dark:border-dark-700 dark:bg-dark-900/40 sm:px-6">
        <span class="inline-flex items-center gap-1.5 font-medium" :class="saved.enabled ? 'text-emerald-700 dark:text-emerald-400' : 'text-gray-500'">
          <span class="h-2 w-2 rounded-full bg-current" />{{ label(saved.enabled ? 'active' : 'inactive') }}
        </span>
        <span class="text-gray-500">{{ label('scope') }} <b class="font-medium text-gray-800 dark:text-gray-200">#{{ saved.group_id }}</b></span>
        <span class="text-gray-500">{{ label('account') }} <b class="font-medium text-gray-800 dark:text-gray-200">#{{ saved.account_id }}</b></span>
        <span class="flex min-w-0 items-center gap-1.5 text-gray-600 dark:text-gray-300"><Icon name="globe" size="sm" /><span class="break-all">{{ saved.host }}</span></span>
        <button type="button" class="ml-auto inline-flex items-center gap-1.5 text-sm text-primary-700 hover:underline disabled:cursor-not-allowed disabled:opacity-50 dark:text-primary-300"
          :disabled="saving || dirty" @click="load"><Icon name="refresh" size="sm" />{{ label('reload') }}</button>
      </div>
      <div v-else-if="saved" class="space-y-2 px-6 pb-6 text-sm">
        <p class="font-semibold">{{ label('notConfigured') }}</p><p>{{ label('setup') }}</p>
        <code>gateway.image_http_fallback</code>
      </div>
    </div>

    <template v-if="saved?.configured && form">
      <div class="grid items-stretch gap-4 xl:grid-cols-[minmax(285px,0.93fr)_minmax(0,1.8fr)]">
        <section class="card min-w-0 p-5 sm:p-6">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <h3 class="font-semibold">{{ label('codes') }}</h3>
            <span class="text-xs text-gray-500 dark:text-gray-400">{{ t('admin.settings.imageFallback.selected', { selected: form.status_codes.length, total: codes.length }) }}</span>
          </div>
          <p class="mb-3 mt-1.5 text-sm text-gray-500 dark:text-gray-400">{{ label('codesHint') }}</p>
          <div class="divide-y divide-gray-100 dark:divide-dark-700">
            <div v-for="code in codes" :key="code" class="flex min-h-14 items-center gap-3 py-3">
              <span class="rounded-md bg-gray-100 px-2 py-0.5 font-mono text-sm font-semibold text-gray-700 dark:bg-dark-700 dark:text-gray-200">{{ code }}</span>
              <span class="flex-1 text-sm">{{ label('code' + code) }}</span>
              <Toggle :data-testid="'fallback-code-' + code" :aria-label="code + ' ' + label('code' + code)"
                :disabled="saving || loading || !form.enabled" :model-value="form.status_codes.includes(code)"
                @update:model-value="on => form && pick(form.status_codes, code, on)" />
            </div>
          </div>
        </section>
        <section class="card min-w-0 p-5 sm:p-6">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <h3 class="font-semibold">{{ label('routes') }}</h3>
            <span class="text-xs text-gray-500 dark:text-gray-400">{{ t('admin.settings.imageFallback.selected', { selected: form.models.length, total: saved.routes.length }) }}</span>
          </div>
          <p class="mb-3 mt-1.5 text-sm text-gray-500 dark:text-gray-400">{{ label('routesHint') }}</p>
          <div class="divide-y divide-gray-100 dark:divide-dark-700">
            <div v-for="pair in saved.routes" :key="pair.from" class="flex min-h-14 items-center justify-between gap-3 py-3">
              <div class="grid min-w-0 flex-1 gap-1 text-[13px] sm:grid-cols-[minmax(0,1fr)_20px_minmax(0,1.23fr)] sm:items-center sm:gap-2">
                <span class="break-all font-mono"><span class="sr-only">{{ label('from') }}</span>{{ pair.from }}</span>
                <span class="hidden text-gray-400 sm:block"><Icon name="arrowRight" size="sm" /></span>
                <span class="flex min-w-0 items-center gap-1 break-all font-mono text-primary-700 dark:text-primary-300">
                  <Icon name="arrowRight" size="xs" class="shrink-0 sm:hidden" /><span class="sr-only">{{ label('to') }}</span>{{ pair.to }}
                </span>
              </div>
              <Toggle :data-testid="'fallback-model-' + pair.from" :aria-label="pair.from + ' → ' + pair.to"
                :disabled="saving || loading || !form.enabled" :model-value="form.models.includes(pair.from)"
                @update:model-value="on => form && pick(form.models, pair.from, on)" />
            </div>
          </div>
        </section>
      </div>
      <p class="flex items-start gap-2 px-1 text-sm text-gray-500 dark:text-gray-400">
        <Icon name="infoCircle" size="sm" class="mt-0.5 shrink-0" />
        <span>{{ label('notice') }} {{ label('fee') }}</span>
      </p>
    </template>

    <div v-if="error" role="alert" class="flex items-center justify-between gap-2 rounded-xl bg-red-50 p-4 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">
      <span>{{ error }}</span>
      <button v-if="!saved" type="button" class="btn btn-secondary btn-sm" @click="load">{{ label('reload') }}</button>
    </div>
    <div v-if="saved?.configured && form" class="card flex flex-wrap items-center gap-3 p-4">
      <p role="status" aria-live="polite" class="mr-auto text-sm" :class="invalid || dirty ? 'text-amber-700 dark:text-amber-300' : 'text-emerald-700 dark:text-emerald-400'">
        {{ invalid ? label('choose') : dirty ? label(form.enabled ? 'changed' : 'offHint') : label(confirmed ? 'saved' : 'ready') }}
      </p>
      <button type="button" class="btn btn-secondary btn-sm" :disabled="!dirty || saving || loading" @click="reset">{{ label('reset') }}</button>
      <button type="button" class="btn btn-primary btn-sm" data-testid="fallback-save" :disabled="saving || loading || invalid || !dirty" @click="save">
        {{ label(saving ? 'saving' : 'save') }}
      </button>
    </div>
  </section>
</template>
