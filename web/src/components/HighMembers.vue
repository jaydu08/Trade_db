<script setup lang="ts">
import { ElTooltip } from 'element-plus'

import { computed } from 'vue'
const props = defineProps<{
  days: number
  rising?: boolean
  group: {
    name: string
    gainers?: {symbol:string; name:string | null; change:number}[]
    high_members?: {symbol: string; name: string | null}[]
    high_count?: number
    high_breakouts?: number | null
  }
  compact?: boolean
}>()
const members = computed<{symbol:string; name:string|null; change?:number}[]>(() =>
  (props.rising ? props.group.gainers : props.group.high_members) || [])
const label = computed(() => props.days + (props.rising ? ' 日上涨' : ' 日新高'))
const touch = window.matchMedia('(hover: none)').matches
</script>

<template>
  <ElTooltip v-if="members.length" effect="light" placement="top"
             :trigger="touch ? 'click' : ['hover','focus']" :hide-after="150" :enterable="true">
    <template #content>
      <div class="high-list">
        <strong>{{ group.name }} · {{ label }} {{ members.length }} 只</strong>
        <ul>
          <li v-for="stock in members" :key="stock.symbol">
            <span>{{ stock.name ? stock.name : '名称待补' }}</span>
            <code>{{ stock.symbol }}</code>
            <b v-if="stock.change != null">+{{ stock.change.toFixed(stock.change < 0.01 ? 3 : 2) }}%</b>
          </li>
        </ul>
      </div>
    </template>
    <button type="button" class="high-trigger" :aria-label="group.name + ' ' + label + '名单'">
      <slot>{{ compact ? '新高 ' : '' }}{{ group.high_breakouts }} / {{ group.high_count }}</slot>
    </button>
  </ElTooltip>
  <span v-else><slot>{{ group.high_breakouts == null ? '—' : (compact ? '新高 ' : '') + group.high_breakouts + ' / ' + group.high_count }}</slot></span>
</template>

<style scoped>
.high-trigger{font:inherit;color:var(--accent);background:none;border:0;padding:4px 0;cursor:pointer;text-decoration:underline dotted;text-underline-offset:4px}
.high-list{min-width:190px;max-width:min(310px,75vw);line-height:1.5;color:var(--text);font-size:13px}
.high-list ul{list-style:none;margin:6px 0 0;padding:0;max-height: min(300px,45vh);overflow:auto}
.high-list li{display:flex;justify-content:space-between;gap:14px;padding:5px 0;border-top:1px solid var(--border);overflow-wrap:anywhere;white-space:normal}
.high-list b{color:var(--red);white-space:nowrap}.high-list code{margin-left:auto;color:var(--text-secondary);white-space:nowrap}
</style>
