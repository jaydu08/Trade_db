<script lang="ts">
export interface MarketTheme {
  sector: string
  state: string
  size: number
  up_pct: number | null
  previous_up_pct: number | null
  excess_pp: number | null
  new_high_pct: number | null
  leaders: string[]
}
</script>

<script setup lang="ts">
import { computed } from 'vue'
const props = defineProps<{ themes: MarketTheme[] }>()
// Keep waning participation visible even when the first few groups are all strong.
const highlights = computed(() => {
  const fading = props.themes.find(g => g.state === '退潮')
  const top = props.themes.slice(0, 3)
  if (fading && !top.includes(fading)) top[2] = fading
  return top
})
function pct(v: number | null) {
  return v == null ? '—' : Math.round(v) + '%'
}
</script>

<template>
  <details class="themes">
    <summary>
      <b>行业动向 · 近 5 个交易日</b>
      <span v-for="g in highlights" :key="g.sector" :class="{risk: g.state === '退潮'}">{{ g.sector }} {{ g.state }}</span>
    </summary>
    <div v-for="g in themes" :key="g.sector" class="theme">
      <b :class="{risk: g.state === '退潮'}">{{ g.sector }} · {{ g.state }}</b>
      <span>{{ g.size }} 只 · 上涨占比 {{ pct(g.previous_up_pct) }} → {{ pct(g.up_pct) }}</span>
      <span>相对同池 {{ g.excess_pp == null ? '—' : (g.excess_pp > 0 ? '+' : '') + g.excess_pp.toFixed(1) + 'pp' }}</span>
      <span v-if="g.new_high_pct != null">创 20 日新高 {{ pct(g.new_high_pct) }}</span>
      <span v-if="g.leaders?.length">领涨 {{ g.leaders.join('、') }}</span>
    </div>
    <p>比较慢趋势样本中前后两个 5 交易日区间，每个行业至少 5 只。过半上涨、行业涨幅中位数为正且跑赢同池，视为共振。共振时上涨占比提高至少 20 个百分点为扩散。上期共振后，上涨占比下降至少 20 个百分点或超额转负，优先提示退潮。pp 表示百分点。</p>
  </details>
</template>

<style scoped>
.themes{margin-top:10px;font-size:13px;color:var(--text-secondary)}
summary{cursor:pointer;color:var(--accent)}
summary span{display:inline-block;margin-left:16px}
.theme{display:flex;flex-wrap:wrap;align-items:baseline;gap:3px 18px;border-bottom:1px solid var(--border);padding:7px 0;font-size:12px}
.theme b{min-width:145px;color:var(--text)}
.theme .risk,.risk{color:#975620}
p{font-size:12px;margin-top:8px;line-height:1.65}
@media(max-width:620px){
  .themes{font-size:12px}
  summary b{margin-right:10px}
  summary span{margin:0 10px 0 0}
  .theme{column-gap:10px}
  .theme b{width:100%}
}
</style>
