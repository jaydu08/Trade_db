<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import api from '../api'
import QuantDetails from './QuantDetails.vue'
const props = defineProps<{ payload?: any }>()
const emit = defineEmits<{ updated: [] }>()
const data = computed(() => props.payload || {})
const view = computed(() => data.value.view || { markets: [], briefs: [], new_events: [], issues: [], signals: [] })
const group = ref('全部'), selected = ref<{ code: string; signal?: string } | null>(null)
const issueOpen = ref(false), changesOpen = ref(false), checking = ref(false), message = ref(''), expanded = ref(true)
const rows = computed(() => view.value.markets.filter((r: any) => group.value === '全部' || r.group === group.value))
const changes = computed(() => changesOpen.value ? view.value.new_events : view.value.new_events.slice(0, 4))
const issueCount = computed(() => view.value.issues.length)
let poll: ReturnType<typeof setTimeout> | undefined, disposed = false, autoChecked = false
function n(v: any) { return v == null ? '—' : Number(v).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) }
function pct(v: any, signed = false) { return v == null ? '—' : `${signed && v > 0 ? '+' : ''}${n(v * 100)}%` }
function stamp(v: any) { return v ? new Date(v).toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false, timeZone: 'Asia/Shanghai' }) : '尚无记录' }
function name(code: string) { return view.value.markets.find((r: any) => r.market === code)?.name || code }
function details(code: string, signal?: string) { selected.value = { code, signal } }
async function pollStatus(attempt = 0) {
  if (disposed) return
  try {
    const { data: state } = await api.get('/quant/refresh')
    if (disposed) return
    if (state.status === 'completed') { checking.value = false; message.value = '检查完成，数据日期见各市场；源未更新时不会沿用旧值判断。'; emit('updated'); return }
    if (state.status === 'failed') { checking.value = false; message.value = state.message || '检查失败，保留上次有效数据。'; return }
    if (attempt >= 59) { checking.value = false; message.value = '后台仍在检查，页面会继续自动更新。'; emit('updated'); return }
    poll = setTimeout(() => pollStatus(attempt + 1), 3000)
  } catch { if (!disposed) { checking.value = false; message.value = '检查进度暂时不可用，页面保留现有有效数据。' } }
}
async function checkUpdates() {
  if (checking.value || disposed) return
  checking.value = true; message.value = '后台检查中，页面可继续浏览…'
  try {
    const { data: state } = await api.post('/quant/refresh')
    if (disposed) return
    if (state.status === 'cooldown') { checking.value = false; message.value = `最近已检查，${Math.ceil((state.retry_after || 0) / 60)}分钟后可再试。`; emit('updated'); return }
    if (state.status === 'failed') { checking.value = false; message.value = state.message; return }
    pollStatus()
  } catch { if (!disposed) { checking.value = false; message.value = '无法发起检查，请稍后重试。' } }
}
watch(() => props.payload?.snapshot_id, () => {
  if (!autoChecked && view.value.refresh_recommended) { autoChecked = true; checkUpdates() }
}, { immediate: true })
onBeforeUnmount(() => { disposed = true; if (poll) clearTimeout(poll) })
defineExpose({ checkUpdates })
</script>

<template>
  <section class="quant" aria-label="市场状态与量化信号">
    <header class="q-head"><div><span class="eyebrow">市场脉搏 · 日级观察</span><h3>市场状态与变化</h3><p>看趋势、看压力、看修复。{{ view.markets.length || 9 }}个观察对象，各自按完整日线判断。</p></div><div class="actions"><button :disabled="checking" @click="checkUpdates">{{ checking ? '检查中…' : '检查更新' }}</button><button class="subtle" @click="expanded = !expanded">{{ expanded ? '收起' : '展开' }}</button></div></header>
    <template v-if="expanded">
      <p v-if="message" class="refresh-note" role="status">{{ message }}</p>
      <div v-if="!view.markets.length" class="empty">正在读取市场状态…</div>
      <template v-else>
        <div class="briefs"><div v-for="b in view.briefs" :key="b.group"><small>{{ b.group }}</small><p>{{ b.text }}</p></div></div>
        <div class="status-line"><span>最近完整交易日 <b>{{ [...new Set(view.markets.map((r: any) => r.session_date).filter(Boolean))].join(' / ') }}</b></span><span>后台计算 {{ stamp(data.generated_at) }} · 北京时间</span><button v-if="issueCount" class="issue-link" @click="issueOpen = !issueOpen">{{ issueCount }}项数据说明 {{ issueOpen ? '⌃' : '⌄' }}</button><span v-else class="available">价格与指标数据可用</span></div>
        <div v-if="issueOpen && issueCount" class="issues"><p v-for="(i, ix) in view.issues" :key="ix"><b>{{ i.name }} · {{ i.status }}</b><span>最后有效日期 {{ i.asof || '未知' }}。{{ i.reason }}</span></p><small>检查成功表示已联系数据源，不保证上游已发布新值。旧值保留在详情中，不用于当前缺失信号。</small></div>
        <div class="change-band"><div class="change-heading"><h4>最新变化 <span>{{ view.new_events.length }}</span></h4><small>各对象最新完整日线，非盘中报价</small></div>
          <p v-if="!view.new_events.length" class="no-change">本期暂无新信号。<span>已有状态仍在持续，见下方总览。</span></p>
          <div v-else class="changes"><button v-for="c in changes" :key="`${c.market}:${c.signal_id}`" class="change" :class="c.family" @click="details(c.market, c.signal_id)"><b>{{ name(c.market) }}</b><span>{{ c.label }}</span><small>{{ c.session_date }} →</small></button></div><button v-if="view.new_events.length > 4" class="text-button" @click="changesOpen = !changesOpen">{{ changesOpen ? '收起变化' : `查看全部${view.new_events.length}项变化` }}</button>
        </div>
        <div class="table-heading"><h4>市场总览 <small>{{ view.price_ready }}/{{ view.markets.length }}项价格可用</small></h4><div class="groups"><button v-for="g in ['全部', 'A股', '港股', '美股', '加密']" :key="g" :class="{ active: group === g }" @click="group = g">{{ g }}</button></div></div>
        <div class="market-table" role="region" aria-label="九个市场对象状态总览">
          <div class="market-header" aria-hidden="true"><span>市场 / 收盘</span><span>20日涨跌</span><span>趋势 / 相对强弱</span><span>波动背景</span><span>参与 / 拥挤</span><span>当前状态</span></div>
          <button v-for="r in rows" :key="r.market" class="market-row" :aria-label="`查看${r.name}详情`" @click="details(r.market)">
            <span class="identity"><b>{{ r.name }} <i v-if="r.has_new">新</i></b><span>{{ n(r.price) }} <small>{{ ['BTC', 'ETH'].includes(r.market) ? 'USD' : '' }}</small></span><small>{{ r.session_date?.slice(5) || '待更新' }}{{ ['BTC', 'ETH'].includes(r.market) ? ' UTC日线' : ' 收盘' }}</small></span>
            <span class="return" :class="{ up: r.ret20 > 0, down: r.ret20 < 0 }"><small class="mobile-label">20日</small>{{ pct(r.ret20, true) }}</span>
            <span class="trend"><small class="mobile-label">趋势</small>{{ r.trend }}<small v-if="r.relative_strength" class="relative">较{{ r.relative_strength.benchmark }} {{ r.relative_strength.value > 0 ? '+' : '' }}{{ n(r.relative_strength.value) }}% · 20日</small></span>
            <span class="volatility"><b>{{ r.volatility.source }} {{ n(r.volatility.value) }}% <em :class="{ elevated: r.volatility.state !== '常态' }">{{ r.volatility.state }}</em></b><small>{{ r.volatility.percentile == null ? '历史覆盖待补' : `自身一年P${n(r.volatility.percentile * 100)}` }}<template v-if="r.volatility.note"> · {{ r.volatility.note }}</template></small></span>
            <span class="q-participation"><span>{{ r.participation?.text || '参与度待补' }}</span><small>{{ r.participation?.detail }}</small></span>
            <span class="state"><b class="state-chip" :class="r.tone">{{ r.state }}</b><small>{{ r.state_basis || '详情 →' }}</small></span>
          </button>
        </div>
        <footer><span>{{ view.scope }}</span><span>广度为行情覆盖池，非指数成分股。股票“20日”为交易日，加密为UTC日。</span></footer>
        <div class="forward-summary"><span>上线后观察 <b>{{ view.forward_event_count }}个信号事件</b> · {{ view.forward_completed ? `${view.forward_completed}项期限已到期` : '尚无到期结果' }}</span><details><summary>查看观察口径</summary><p>同一信号跟踪1/3/6个月，分别统计，不当作三个独立信号。未到期不展示胜率。历史回测在各市场详情中。</p><p v-for="(g, i) in data.forward?.groups || []" :key="i">{{ name(g.market) }} · {{ view.signals.find((s: any) => s.market === g.market && s.signal_id === g.signal_id)?.label || g.signal_id }} · {{ g.horizon }}根日K：{{ g.completed }}项到期，{{ g.evaluating }}项观察中</p></details></div>
      </template>
    </template>
    <QuantDetails v-if="selected" :key="`${selected.code}:${selected.signal || ''}`" :data="data" :code="selected.code" :signal="selected.signal" @close="selected = null" />
  </section>
</template>

<style scoped>
.quant{margin:24px 0 34px;color:#293f30;border:1px solid #dfe6da;border-radius:14px;background:#fff;padding:22px 24px}.q-head{display:flex;justify-content:space-between;align-items:flex-start;gap:16px}.eyebrow{font-size:10px;letter-spacing:1.4px;color:#7b8974}.q-head h3{font-size:23px;margin:6px 0 8px;font-weight:600}.q-head p{font-size:12px;color:#7b8675;margin:0;line-height:1.7}.actions{display:flex;gap:6px;white-space:nowrap}button{font:inherit;font-size:12px;border:1px solid #d7dfd0;border-radius:7px;padding:7px 11px;background:#fff;color:#40553c;cursor:pointer}button:disabled{opacity:.6;cursor:wait}.subtle{border-color:transparent;color:#89927f}.briefs{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:0;margin:22px 0 14px;padding:16px 0;background:#f5f7f0;border-radius:10px}.briefs>div{padding:0 17px;border-right:1px solid #e1e7d9}.briefs>div:last-child{border:0}.briefs small{font-size:11px;color:#819073}.briefs p{font-size:13px;font-weight:500;line-height:1.7;margin:6px 0 0}.status-line{display:flex;align-items:center;gap:14px;flex-wrap:wrap;font-size:11px;color:#83907d;line-height:1.7}.status-line b{font-weight:500;color:#5e7056}.issue-link{margin-left:auto;font-size:11px;background:#fff8ea;color:#936b32;border:0;padding:5px 8px}.available{margin-left:auto;color:#617b57}.issues{margin-top:12px;padding:12px 16px;background:#fffaf0;border-radius:8px;color:#896839;font-size:12px;line-height:1.8}.issues p{margin:4px 0;display:flex;gap:14px;flex-wrap:wrap}.issues small{font-size:11px;color:#9a896d}.change-band{border-block:1px solid #e7ebdf;padding:16px 0;margin:18px 0 0}.change-heading,.table-heading{display:flex;justify-content:space-between;align-items:center;gap:12px}.change-heading h4,.table-heading h4{margin:0;font-size:14px;font-weight:600}.change-heading h4 span{font-size:11px;margin-left:5px;background:#edf3e8;border-radius:5px;padding:2px 6px;font-weight:500}.change-heading small{font-size:11px;color:#8d9785}.no-change{font-size:13px;margin:10px 0 0;color:#56674d}.no-change span{font-size:12px;color:#8b9581;margin-left:8px}.changes{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:12px}.change{display:flex;align-items:center;gap:8px;text-align:left;padding:10px;border-color:#e2e7dc;border-left:3px solid #84a08a;min-width:0}.change.pressure,.change.context{border-left-color:#c19a62}.change b{font-size:12px;white-space:nowrap}.change span{font-size:12px}.change small{margin-left:auto;color:#939c8a;font-size:10px;white-space:nowrap}.text-button{border:none;background:none;padding:10px 0 0;color:#63815a}.table-heading{margin:20px 0 8px}.table-heading h4 small{font-size:10px;font-weight:400;color:#93a08a;margin-left:8px}.groups{display:flex;gap:3px}.groups button{font-size:11px;border:0;padding:5px 9px;color:#7b8973}.groups .active{color:#2e4934;background:#eaf0e3}.market-header,.market-row{display:grid;grid-template-columns:1.15fr .65fr 1.1fr 1.65fr .9fr;gap:16px;align-items:center}.market-header{font-size:11px;color:#8f9b85;padding:10px 12px;border-bottom:1px solid #e6ebdf}.market-row{border:0;border-bottom:1px solid #e9ede3;border-radius:0;width:100%;padding:13px 12px;text-align:left;font-weight:400}.market-row:last-child{border-bottom:0}.market-row:hover,.market-row:focus-visible{background:#f5f8f0;outline-color:#8aab78}.identity{display:grid;grid-template-columns:1fr;gap:3px}.identity b{font-size:13px}.identity>span{font-size:12px}.identity small,.volatility small,.state small{font-size:10px;color:#94a08b;display:block;line-height:1.6}.identity i{font-style:normal;font-size:9px;background:#e5efda;color:#648246;padding:1px 4px;margin-left:3px}.return{font-size:14px;font-variant-numeric:tabular-nums}.up{color:#527b5c}.down{color:#ac7054}.trend{font-size:12px;line-height:1.7;color:#65775b}.volatility b{font-size:12px;font-weight:500}.volatility em{font-style:normal;font-size:10px;color:#839476;margin-left:4px}.volatility .elevated{color:#a17b47}.volatility small{margin-top:4px}.state{text-align:right}.state-chip{font-weight:400;font-size:11px;padding:5px 8px;display:inline-block;border-radius:5px;white-space:nowrap;background:#f0f3eb;color:#6a7b5e}.state-chip.pressure{background:#fff2e0;color:#a47433}.state-chip.repair{background:#edf3fa;color:#5b7b9e}.state-chip.positive{background:#eaf2e4;color:#4f784c}.state-chip.muted{background:#f3f3ef;color:#9a9f92}.state small{margin-top:5px}footer{display:flex;justify-content:space-between;gap:14px;flex-wrap:wrap;margin-top:12px;font-size:10px;line-height:1.7;color:#9aa38f}.forward-summary{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;margin-top:18px;padding-top:16px;border-top:1px solid #e9ede2;font-size:11px;color:#8a9680}.forward-summary b{font-weight:500;color:#617458}.forward-summary details{max-width:60%;text-align:right}.forward-summary details[open]{text-align:left}.forward-summary p{font-size:11px;line-height:1.8}.forward-summary summary{cursor:pointer}.refresh-note{font-size:12px;color:#7d8b6c;padding:8px 12px;background:#f4f7ee;border-radius:7px;line-height:1.7}.empty{padding:26px;font-size:13px;color:#8f9b83}.mobile-label{display:none}@media(max-width:1000px){.briefs{grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}.briefs>div:nth-child(2){border:0}.market-header,.market-row{grid-template-columns:1fr .65fr 1fr 1.3fr .9fr;gap:10px}.quant{padding:18px}.change small{display:none}}@media(max-width:650px){.quant{padding:16px 12px;border-radius:10px}.q-head h3{font-size:19px}.q-head p{font-size:11px}.q-head{gap:8px}.actions{gap:0}.actions button{padding:6px;font-size:11px}.eyebrow{font-size:9px}.briefs{margin-top:16px;padding:12px 0;gap:12px}.briefs>div{padding:0 11px}.briefs p{font-size:12px}.status-line{gap:5px 10px}.issue-link{margin-left:0}.change-heading small{display:none}.no-change{font-size:12px;line-height:1.8}.no-change span{display:block;margin-left:0}.table-heading{align-items:flex-start}.table-heading h4 small{display:block;margin:4px 0 0}.groups{flex-wrap:wrap;justify-content:flex-end}.groups button{padding:4px 6px}.market-header{display:none}.market-row{grid-template-columns:1fr 1fr;gap:8px 12px;padding:14px 5px}.identity{grid-row:span 2}.return{text-align:right}.trend{font-size:11px;text-align:right}.volatility{grid-column:1;min-width:0}.volatility small{font-size:9px}.state{grid-column:2}.mobile-label{display:inline;font-size:10px;font-weight:400;color:#99a38d;margin-right:5px}.forward-summary{flex-direction:column}.forward-summary details{max-width:100%;text-align:left}.changes{grid-template-columns:1fr}.change-heading h4{font-size:13px}footer{font-size:9px}}
@media(min-width:651px){.identity{grid-template-columns:auto 1fr;gap:3px 8px;align-items:center}.identity>span{text-align:right}.identity>small{grid-column:1/-1}.identity>span small{display:inline}}
</style>

<style scoped>
.market-header,.market-row{grid-template-columns:1.1fr .6fr 1.1fr 1.4fr 1.3fr .9fr;gap:12px}
.relative,.q-participation small{display:block;font-size:10px;color:#8a9882;line-height:1.6;margin-top:4px}
.q-participation{font-size:11px;color:#5d7254;line-height:1.7;min-width:0}
.market-row>span{min-width:0}.identity{grid-template-columns:1fr}.identity>span{text-align:left}
@media(max-width:1000px){.market-header,.market-row{grid-template-columns:1fr .6fr 1fr 1.25fr 1.2fr .85fr;gap:9px}}
@media(max-width:650px){.market-row{grid-template-columns:1fr 1fr;gap:8px 12px}.state{grid-row:3;grid-column:2}.q-participation{grid-column:1/-1;grid-row:4;padding-top:5px;border-top:1px dashed #e9ede3;display:flex;justify-content:space-between;gap:8px}.q-participation small{margin:0;font-size:10px;text-align:right}.relative{font-size:9px}}
</style>
