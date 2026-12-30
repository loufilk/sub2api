<template>
  <section class="card space-y-3 p-4 text-sm">
    <div class="flex flex-wrap items-center gap-2">
      <button class="font-semibold" data-testid="output-toggle" :aria-expanded="open" @click="toggle">
        {{ open ? '▾' : '▸' }} {{ label('title') }}
      </button>
      <NewFeatureBadge :notice-id="NEW_FEATURE_NOTICES.outputQuality" :user-id="userId" />
      <span class="text-xs text-gray-500">{{ label('scope') }}</span>
      <button v-if="open" class="btn btn-secondary btn-sm ml-auto" data-testid="output-refresh" :disabled="loading" @click="load">
        {{ t(loading ? 'qualityOps.loading' : 'qualityOps.refresh') }}
      </button>
    </div>
    <template v-if="open">
      <p class="text-xs leading-5 text-gray-600 dark:text-gray-300">{{ label('rules') }}</p>
      <p v-if="failed" role="alert" class="text-red-600 dark:text-red-400">{{ label('failed') }}</p>
      <template v-if="report">
        <div class="flex flex-wrap items-center gap-2">
          <span class="mr-auto font-medium">{{ date(report.start) }} – {{ date(report.end) }}</span>
          <input v-model.trim="model" type="search" :aria-label="label('model')" :placeholder="label('model')" class="input max-w-48" />
          <input v-model.trim="account" inputmode="numeric" :aria-label="label('account')" :placeholder="label('account')" class="input max-w-36" />
        </div>
        <div v-if="filtered.length" class="overflow-x-auto">
          <table class="w-full whitespace-nowrap text-left text-xs tabular-nums">
            <thead>
              <tr>
                <th v-for="key in columns" :key="key" scope="col" class="p-2">{{ label(key) }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in visible" :key="row.account_id + '/' + row.model" class="border-t dark:border-gray-700">
                <td class="p-2">#{{ row.account_id }}</td>
                <td class="max-w-64 whitespace-normal break-all p-2">{{ row.model }}</td>
                <td class="p-2 font-medium" :class="tone[row.severity]">
                  {{ row.severity === 'none' ? '' : label(row.severity) }} {{ label(row.state) }}
                  <div v-if="row.statistical_state" class="text-gray-600 dark:text-gray-300">
                    <span :class="tone[row.statistical_severity ?? 'none']">
                      {{ label('statistics') }} · {{ row.statistical_severity && row.statistical_severity !== 'none' ? label(row.statistical_severity) : '' }}
                      {{ label(row.statistical_state) }}
                    </span>
                  </div>
                </td>
                <td class="p-2 font-semibold" :class="row.mismatches ? tone.red : ''">{{ row.mismatches }}</td>
                <td class="p-2">{{ row.samples }}</td>
                <td class="p-2">{{ metric(row.p50) }}</td>
                <td class="p-2">{{ metric(row.baseline) }}</td>
                <td class="p-2">{{ row.samples ? row.drop.toFixed(2) + '%' : '—' }}</td>
                <td class="p-2">{{ metric(row.duration_ms) }} / {{ metric(row.base_duration_ms) }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="pages > 1" class="mt-2 flex items-center justify-end gap-3">
            <button class="btn btn-secondary btn-sm" :disabled="page === 1" @click="page--">{{ label('prev') }}</button>
            {{ page }} / {{ pages }}
            <button class="btn btn-secondary btn-sm" :disabled="page === pages" @click="page++">{{ label('next') }}</button>
          </div>
        </div>
        <p v-else>{{ label(report.rows.length ? 'noMatch' : 'empty') }}</p>
      </template>
    </template>
  </section>
</template>

<script setup lang="ts">
import { computed, ref, shallowRef, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { getOutputQuality } from '@/api/admin/outputQuality'
import NewFeatureBadge from '@/components/common/NewFeatureBadge.vue'
import { NEW_FEATURE_NOTICES } from '@/constants/newFeatureNotices'
import type { OutputQualityReport } from '@/types/outputQuality'

defineProps<{ userId: number }>()
const { t, locale } = useI18n()
const label = (key: string) => t('qualityOps.output.' + key)
const date = (value: string) => new Date(value).toLocaleString(locale.value)
const metric = (value: number) => value ? value.toFixed(1) : '—'
const tone = { red: 'text-red-700 dark:text-red-400', yellow: 'text-amber-700 dark:text-amber-400', none: '' }
const columns = ['account', 'model', 'state', 'mismatches', 'samples', 'p50', 'baseline', 'drop', 'duration']
const open = ref(false)
const loading = ref(false)
const failed = ref(false)
const report = shallowRef<OutputQualityReport>()
const model = ref('')
const account = ref('')
const page = ref(1)
const size = 25
const filtered = computed(() => (report.value?.rows ?? []).filter(row =>
  (!account.value || String(row.account_id) === account.value) &&
  row.model.toLowerCase().includes(model.value.toLowerCase())))
const pages = computed(() => Math.ceil(filtered.value.length / size))
const visible = computed(() => filtered.value.slice((page.value - 1) * size, page.value * size))
watch([model, account, report], () => { page.value = 1 })

function toggle() {
  open.value = !open.value
  if (open.value && !loading.value) void load()
}

async function load() {
  failed.value = false
  loading.value = true
  report.value = undefined
  try {
    report.value = await getOutputQuality()
  } catch {
    failed.value = true
  } finally {
    loading.value = false
  }
}
</script>
