<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import api from '../api'
import ParticipationDetails from './ParticipationDetails.vue'
const props = defineProps<{ data: any; code: string; signal?: string }>()
const emit = defineEmits<{ close: [] }>()
const tab = ref('state'), busy = ref(true), error = ref(''), events = ref<any[]>([]), research = ref<any[]>([])
const horizon = ref(['BTC', 'ETH'].includes(props.code) ? 180 : 126), period = ref('all'), sampling = ref('primary'), sort = ref('date')
const picked = ref<any>(null), closeButton = ref<HTMLButtonElement | null>(null)
const drawer = ref<HTMLElement | null>(null)
const market = computed(() => props.data.markets?.find((m: any) => m.market === props.code) || {})
const signals = computed(() => (props.data.signals || []).filter((s: any) => s.market === props.code && (!props.signal || s.signal_id === props.signal) && !(props.code === 'CYB' && market.value.iv_atm30 && s.signal_id === 'IV90_DOWN')))
const viewSignals = computed(() => props.data.view?.signals || [])
const description = (s: any) => viewSignals.value.find((v: any) => v.market === props.code && v.signal_id === s.signal_id)
const label = (id: string) => (props.code === 'CYB' && id === 'IV90_DOWN' ? '旧QVIX研究 · ' : '') + (viewSignals.value.find((v: any) => v.market === props.code && v.signal_id === id)?.label || id)
const quality: Record<string, string> = { ok: '可用', pending: '等待发布', stale: '待恢复', missing: '暂缺', not_applicable: '不使用', invalid: '数据无效', insufficient_history: '历史不足', source_conflict: '来源待核对' }
const metricNames: Record<string, string> = { iv: '隐波', iv_q90_1y: '隐波前一年90分位', rv_20: 'RV20', rv_q90_1y: 'RV前一年90分位', ret_20: '20日收益', close: '收盘', ma_20: 'MA20', ma_200: 'MA200', prior_20_close_high: '此前20日收盘高点', rsi_14: 'RSI14', drawdown_1y: '一年回撤', previous_rsi_14: '前日RSI', previous_close: '前日收盘', previous_ma_20: '前日MA20', previous_ma_200: '前日MA200', fng_delayed: '延迟恐贪', previous_fng_delayed: '前日延迟恐贪', fng_prior30_min: '此前30日恐贪最低' }
function n(v: any) { return v == null ? '—' : Number(v).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) }
function pct(v: any) { return v == null ? '—' : `${n(v * 100)}%` }
function value(v: any, unit: string) { return v == null ? '—' : unit === 'ratio' ? pct(v) : `${n(v)}${unit === 'volatility_pct' ? '%' : ''}` }
function evaluation(e: any) { return [...(e.forward || []), ...(e.historical_evaluations || [])].find((v: any) => v.horizon === Number(horizon.value)) }
const filtered = computed(() => events.value.filter(e => !props.signal || e.signal_id === props.signal).sort((a, b) => sort.value === 'mae' ? (evaluation(a)?.mae ?? Infinity) - (evaluation(b)?.mae ?? Infinity) : b.session_date.localeCompare(a.session_date)))
const evidence = computed(() => research.value.filter(r => (!props.signal || r.signal_id === props.signal) && r.holding_period === Number(horizon.value) && r.period === period.value && r.sampling_interval === (sampling.value === 'primary' ? (['BTC', 'ETH'].includes(props.code) ? 181 : 127) : (['BTC', 'ETH'].includes(props.code) ? 91 : 64))))
const chart = computed(() => market.value.chart || [])
function xy(i: number, price: number) { const values = chart.value.map((p: any) => p.close); const lo = Math.min(...values), hi = Math.max(...values); return [12 + i * 876 / Math.max(1, values.length - 1), 136 - (price - lo) * 120 / Math.max(.0000001, hi - lo)] }
const line = computed(() => chart.value.map((p: any, i: number) => xy(i, p.close).join(',')).join(' '))
const dots = computed(() => filtered.value.flatMap(e => { const i = chart.value.findIndex((p: any) => p.date === e.session_date); return i < 0 ? [] : [{ ...e, x: xy(i, chart.value[i].close)[0], y: xy(i, chart.value[i].close)[1] }] }))
const previousFocus = document.activeElement as HTMLElement | null
const previousOverflow = document.body.style.overflow
let disposed = false
function escape(e: KeyboardEvent) {
  if (e.key === 'Escape') emit('close')
  if (e.key === 'Tab') {
    const items = Array.from(drawer.value?.querySelectorAll<HTMLElement>('button,select,summary,[tabindex="0"]') || []).filter(el => el.getClientRects().length)
    const first = items[0], last = items[items.length - 1]
    if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last?.focus() }
    else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first?.focus() }
  }
}
onMounted(async () => {
  closeButton.value?.focus(); document.addEventListener('keydown', escape); document.body.style.overflow = 'hidden'
  try {
    const [a, b] = await Promise.all([api.get('/quant/events', { params: { market: props.code, limit: 300 } }), api.get('/quant/evidence', { params: { market: props.code } })])
    if (!disposed) { events.value = (a.data.events || []).filter((e: any) => e.market === props.code); research.value = (b.data.records || []).filter((e: any) => e.market === props.code) }
  } catch { if (!disposed) error.value = '历史资料暂时读取失败，当前市场状态仍可查看。' }
  finally { if (!disposed) busy.value = false }
})
onBeforeUnmount(() => { disposed = true; document.removeEventListener('keydown', escape); document.body.style.overflow = previousOverflow; previousFocus?.focus() })
</script>

<template>
  <Teleport to="body"><div class="quant-shade" @click.self="emit('close')"><section ref="drawer" class="quant-drawer" role="dialog" aria-modal="true" :aria-label="`${market.name || code}指标详情`">
    <header><div><small>市场状态详情 · {{ market.session_date || '日期待更新' }}</small><h3>{{ market.name || code }}</h3></div><button ref="closeButton" aria-label="关闭市场详情" @click="emit('close')">关闭 ×</button></header>
    <nav><button v-for="t in [{ id: 'state', name: '状态与指标' }, { id: 'events', name: '历史变化' }, { id: 'research', name: '回测证据' }]" :key="t.id" :class="{ active: tab === t.id }" @click="tab = t.id">{{ t.name }}</button></nav>
    <p v-if="error" class="warning">{{ error }}</p>
    <template v-if="tab === 'state'">
      <div class="facts"><div>收盘价<b>{{ n(market.price) }}</b></div><div>20日收益<b>{{ pct(market.features?.ret_20) }}</b></div><div>MA20 / MA200<b>{{ n(market.features?.ma_20) }} / {{ n(market.features?.ma_200) }}</b></div><div>RSI14<b>{{ n(market.features?.rsi_14) }}</b></div><div>自身RV20（年化）<b>{{ n(market.features?.rv_20) }}%</b></div><div>RV历史百分位<b>{{ pct(market.features?.rv_percentile_1y) }}</b></div></div>
      <div v-if="market.iv_atm30" class="source"><b>{{ market.iv_atm30.name }}</b><p>{{ quality[market.iv_atm30.quality] || '待核对' }} · {{ n(market.iv_atm30.value) }}%（{{ market.iv_atm30.session_date }}）<br>自身历史百分位 {{ pct(market.iv_atm30.percentile_1y) }} · 前一年90分位 {{ n(market.iv_atm30.q90_1y) }}%<br>此前252个交易日有效覆盖 {{ market.iv_atm30.window?.valid }}/252；{{ market.iv_atm30.history_quality === 'ok' ? '历史覆盖可用' : '历史不足，暂不判断高位' }}</p><p>{{ market.iv_atm30.pressure_state === true ? '当前：新隐波高位且指数20日下跌' : market.iv_atm30.pressure_state === false ? '当前：不满足高隐波下跌组合' : '当前：数据不足以判断高隐波组合' }}</p><small>159915 ETF期权收盘推算，非原QVIX；{{ market.iv_atm30.tenor_method === 'nearest_31_35d_flat_iv_approximation' ? '本日用31–35日最近期限近似30日；' : '' }}当前值不代表可成交报价。新口径暂无收益回测，不沿用旧胜率。</small><details><summary>本次期权组合与计算口径</summary><p v-for="note in market.iv_atm30.limitations" :key="note">{{ note }}</p><pre>{{ JSON.stringify({ tenor_method: market.iv_atm30.tenor_method, terms: market.iv_atm30.terms, window: market.iv_atm30.window, feed: market.iv_atm30.feed }, null, 2) }}</pre></details></div>
      <component :is="market.iv_atm30 ? 'details' : 'div'" class="source"><summary v-if="market.iv_atm30">旧QVIX研究记录（独立保留，不用于新隐波）</summary><b>{{ market.iv_name }}</b><p v-if="market.iv_applicable === false">仅使用SOX自身RV，不接入隐波代理或其他对象的胜率。</p><p v-else>{{ quality[market.iv_quality] || '待核对' }} · 最后有效值 {{ n(market.iv_last_value) }}%（{{ market.iv_last_session || '无有效日期' }}）<br>当前隐波历史百分位 {{ pct(market.features?.iv_percentile_1y) }}；前一年90分位阈值 {{ n(market.features?.iv_q90_1y) }}%</p><small>RV回看已发生的波动；隐波来自期权定价。百分位不是未来上涨概率。</small></component>
      <h4>这个市场正在表达什么</h4>
      <ParticipationDetails :context="market.participation" />
      <details v-if="market.iv_atm30" class="rule"><summary><span>新ATM隐波高位且走势下行</span><b>{{ market.iv_atm30.pressure_state === true ? '条件成立' : market.iv_atm30.pressure_state === false ? '条件未满足' : '历史或当日数据不足' }}</b></summary><p>自算隐波 {{ n(market.iv_atm30.value) }}% ≥ 自身此前一年90分位 {{ n(market.iv_atm30.q90_1y) }}%，且创业板指20日收益 {{ pct(market.features?.ret_20) }} &lt; 0。</p><small>独立新口径，暂无回测胜率；不回补首次触发，不借用旧QVIX事件。</small></details>
      <details v-for="s in signals" :key="s.signal_id" class="rule"><summary><span>{{ label(s.signal_id) }}</span><b>{{ description(s)?.state === true ? '持续成立' : description(s)?.state === false ? '条件未满足' : '数据待恢复' }}</b></summary><p v-if="description(s)?.explanation">{{ description(s).explanation }}</p><p v-if="s.state === true">起于 {{ s.episode_start }} · 持续 {{ s.episode_duration_bars }} 根日K{{ s.new_event ? ' · 本期新增' : '' }}{{ s.event_start_uncertain ? ' · 起点尚不确定' : '' }}</p><div v-for="(t, i) in s.thresholds" :key="i" class="condition">{{ metricNames[t.metric] || t.metric }}：{{ value(t.value, t.unit) }} {{ t.operator }} {{ value(t.threshold, t.unit) }}</div><small v-if="s.state == null">输入缺失时不认定首次触发；已知不满足的条件单独说明。</small></details>
    </template>
    <template v-else>
      <div class="controls"><label>持有期<select v-model="horizon" aria-label="信号持有期"><option v-for="h in (['BTC', 'ETH'].includes(code) ? [30, 90, 180] : [21, 63, 126])" :key="h" :value="h">{{ h }} {{ ['BTC', 'ETH'].includes(code) ? 'UTC天' : '交易日' }}</option></select></label><label v-if="tab === 'research'">历史分段<select v-model="period"><option value="all">全历史</option><option value="pre2023">2023年前（剔除跨界退出）</option><option value="2023plus">2023年以来（非前瞻）</option></select></label><label v-if="tab === 'research'">取样<select v-model="sampling"><option value="primary">主取样：半年冷却</option><option value="sensitivity">敏感性：三月冷却</option></select></label></div>
      <p v-if="busy" class="note">读取本地历史资料…</p>
      <template v-if="tab === 'events'">
        <div v-if="chart.length" class="chart"><svg viewBox="0 0 900 150" role="img" aria-label="已完成日线与历史事件"><polyline :points="line" fill="none" stroke="#416f50" stroke-width="2"/><circle v-for="e in dots" :key="e.id" :cx="e.x" :cy="e.y" r="4" fill="#bb8144" tabindex="0" @click="picked = e" @keydown.enter="picked = e"><title>{{ e.session_date }} {{ label(e.signal_id) }}</title></circle></svg><small>最近180根完整日K；圆点为已记录变化，可点击查看。</small></div>
        <div class="heading"><h4>信号事件</h4><select v-model="sort" aria-label="事件排序"><option value="date">最新变化</option><option value="mae">最坏浮亏优先</option></select></div><p class="note">全部有效变化；历史回补与上线后观察分开，不等同于回测取样。</p>
        <div class="scroll"><table><thead><tr><th>日期 / 变化</th><th>入场 / 退出</th><th>状态</th><th>净收益 / 最坏浮亏</th><th>类型</th></tr></thead><tbody><tr v-for="e in filtered.slice(0, 100)" :key="e.id" tabindex="0" @click="picked = e" @keydown.enter="picked = e"><td>{{ e.session_date }}<br>{{ label(e.signal_id) }}</td><td>{{ evaluation(e)?.entry_date || '等待完整K线' }}<br>{{ evaluation(e)?.exit_date || '未到期' }}</td><td>{{ e.status === 'revised_out' ? '修订后撤销' : evaluation(e)?.status === 'completed' ? '已到期' : evaluation(e)?.status === 'data_gap' ? '区间缺数据' : '观察中' }}</td><td>{{ pct(evaluation(e)?.net_return) }} / {{ pct(evaluation(e)?.mae) }}</td><td>{{ e.origin === 'prospective' ? '上线后观察' : '历史回补' }}</td></tr></tbody></table></div>
        <details v-if="picked" open><summary>{{ picked.session_date }} · 当时指标、来源及修订记录</summary><pre>{{ JSON.stringify(picked, null, 2) }}</pre></details>
      </template>
      <template v-else><h4>历史表现，不是当前上涨概率</h4><p class="note">股票扣0.2%、加密扣0.4%模拟摩擦；收益与最坏浮亏均为对应持有期。不同规则、市场分别统计。</p><div class="scroll"><table><thead><tr><th>规则</th><th>盈利 / 完成</th><th>95%置信区间</th><th>中位 / 平均收益</th><th>最坏浮亏 / 最差期末</th><th>匹配 / 无条件基准</th></tr></thead><tbody><tr v-for="r in evidence" :key="r.signal_id"><td>{{ label(r.signal_id) }}<br><small>{{ r.sampling_interval }}根间隔{{ r.overlapping_windows ? ' · 窗口重叠' : '' }}</small></td><td>{{ r.wins }}/{{ r.completed_events }}</td><td>{{ n(r.confidence_interval?.[0]) }}%–{{ n(r.confidence_interval?.[1]) }}%</td><td>{{ n(r.median_return_pct) }}% / {{ n(r.mean_return_pct) }}%</td><td class="risk">{{ n(r.worst_mae_pct) }}% / {{ n(r.worst_terminal_return_pct) }}%</td><td>{{ n(r.matched_state_baseline?.win_rate_pct) }}% / {{ n(r.unconditional_baseline?.win_rate_pct) }}%</td></tr></tbody></table><p v-if="!busy && !evidence.length" class="note">该分段尚无已完成样本。</p></div></template>
    </template>
    <details class="technical"><summary>来源、公式与数据限制</summary><p v-for="note in data.notes" :key="note">{{ note }}</p><pre>{{ JSON.stringify({ formula_version: data.formula_version, research_version: data.research_version, price_feed: market.price_feed, iv_source: market.iv_source, windows: market.windows, research_coverage: market.research_coverage }, null, 2) }}</pre></details>
  </section></div></Teleport>
</template>

<style scoped>
.quant-shade{position:fixed;inset:0;background:#172b204d;z-index:2000;display:flex;justify-content:flex-end}.quant-drawer{width:min(940px,100%);height:100%;overflow:auto;background:#fcfdf9;padding:24px;box-sizing:border-box;color:#2a4031;box-shadow:-8px 0 40px #10291b15}header,.heading{display:flex;justify-content:space-between;align-items:center;gap:12px}header h3{font-size:22px;margin:5px 0}small,.note{font-size:12px;color:#748172;line-height:1.7}button,select{font:inherit;font-size:12px;border:1px solid #d8e0d3;border-radius:7px;padding:7px 11px;background:white;color:#40563e;cursor:pointer}nav{display:flex;gap:8px;margin:22px 0}nav .active{background:#2e4934;color:white}.facts{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:18px;padding:20px;background:#f0f4eb;font-size:12px;color:#71816a;border-radius:10px}.facts b{display:block;color:#2e4934;margin-top:7px;font-size:16px}.source{padding:18px 0;font-size:13px;line-height:1.8}.source p{margin:8px 0}h4{font-size:14px;margin:20px 0 12px}.rule{border-top:1px solid #e1e7dc;padding:12px 0}.rule summary{display:flex;justify-content:space-between;gap:12px;font-size:13px}.rule b{font-size:11px;color:#69795c;white-space:nowrap}.rule p,.condition{font-size:12px;line-height:1.8}.controls{display:flex;flex-wrap:wrap;gap:12px;margin-bottom:16px}.controls label{display:flex;gap:7px;align-items:center;font-size:12px}.chart{padding:12px;background:white;border:1px solid #e1e7da;border-radius:8px}.chart svg{width:100%;max-height:180px}.chart circle{cursor:pointer}.scroll{overflow:auto;max-height:480px;border:1px solid #e0e6d9;border-radius:8px}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:12px}td,th{padding:12px;text-align:left;border-bottom:1px solid #e5e9df}th{background:#edf2e8;position:sticky;top:0}.scroll tbody tr{cursor:pointer}.scroll tbody tr:hover{background:#f0f4eb}.risk,.warning{color:#a65c3e}.technical{border-top:1px solid #e0e6d8;margin:24px 0;padding-top:16px;font-size:12px;color:#75806d;line-height:1.7}summary{cursor:pointer}pre{font-size:11px;max-height:320px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;background:#eef1e9;padding:12px}@media(max-width:600px){.quant-drawer{padding:18px}.facts{grid-template-columns:repeat(2,minmax(0,1fr));padding:14px;gap:15px}.facts b{font-size:14px}.controls{gap:8px}}
</style>
