<script setup lang="ts">
import { ElTooltip } from 'element-plus'

defineProps<{
  group: {
    name: string
    high20_members?: {symbol: string; name: string | null}[]
    high20_count?: number
    high20_breakouts?: number | null
  }
  compact?: boolean
}>()
const touch = window.matchMedia('(hover: none)').matches
</script>

<template>
  <ElTooltip v-if="group.high20_members?.length" effect="light" placement="top"
             :trigger="touch ? 'click' : ['hover','focus']" :hide-after="150" :enterable="true">
    <template #content>
      <div class="high-list">
        <strong>{{ group.name }} · 20 日新高 {{ group.high20_members.length }} 只</strong>
        <ul>
          <li v-for="stock in group.high20_members" :key="stock.symbol">
            <span>{{ stock.name && stock.name !== stock.symbol ? stock.name : '名称待补' }}</span>
            <code>{{ stock.symbol }}</code>
          </li>
        </ul>
      </div>
    </template>
    <button type="button" class="high-trigger" :aria-label="group.name + ' 20 日新高名单'">
      {{ compact ? '新高 ' : '' }}{{ group.high20_breakouts }} / {{ group.high20_count }}
    </button>
  </ElTooltip>
  <span v-else>{{ group.high20_breakouts == null ? '—' : (compact ? '新高 ' : '') + group.high20_breakouts + ' / ' + group.high20_count }}</span>
</template>

<style scoped>
.high-trigger{font:inherit;color:var(--accent);background:none;border:0;padding:4px 0;cursor:pointer;text-decoration:underline dotted;text-underline-offset:4px}
.high-list{min-width:190px;max-width:min(310px,75vw);line-height:1.5;color:var(--text);font-size:13px}
.high-list ul{list-style:none;margin:6px 0 0;padding:0;max-height: min(300px,45vh);overflow:auto}
.high-list li{display:flex;justify-content:space-between;gap:14px;padding:5px 0;border-top:1px solid var(--border);overflow-wrap:anywhere;white-space:normal}
.high-list code{color:var(--text-secondary);white-space:nowrap}
</style>
