<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import api from '../api'

type Market = 'spot' | 'futures' | 'onchain'
type SortKey = 'period_change' | 'price' | 'volume_24h' | 'relative_change_percent' | 'hourly_volume_ratio' | 'depth_impact_percent' | 'oi_change_percent' | 'oi_notional' | 'funding_rate_percent' | 'liquidity' | 'market_cap' | 'fdv' | 'age_hours' | 'updated'
const market = ref<Market>('spot')
const assetGroup = ref('crypto')
const period = ref('12h')
const risk = ref('visible')
const query = ref('')
const pushed = ref(false)
const focused = ref(true)
const sortKey = ref<SortKey>('period_change')
const sortDirection = ref<'asc' | 'desc'>('desc')
const loading = ref(false)
const error = ref('')
const payload = ref<any>({ items: [], available_chains: [], health: {}, counts: {} })
const selected = ref<any>(null)
const page = ref(1)
const chain = ref('all')
const periods = computed(() => market.value === 'onchain' ? ['24h', '3d', '7d', '30d'] : ['12h', '3d', '7d', '30d'])
const labels: Record<string, string> = { '12h': '12小时', '24h': '24小时', '3d': '3天', '7d': '7天', '30d': '30天' }
const dataReady = computed(() => !error.value && payload.value.market === market.value && payload.value.period === period.value &&
  (market.value === 'onchain' ? payload.value.risk === risk.value && payload.value.chain === chain.value : payload.value.asset_group === assetGroup.value))
const marketStatus = computed(() => payload.value.health?.[market.value])
const focusEnabled = computed(() => market.value !== 'onchain' && assetGroup.value === 'crypto' && focused.value)
const statusNames: Record<string, string> = {
  spot: '币安现货', futures: '币安合约', onchain: '链上报价', tg_quotes: 'TG 监控', discovery: '热门池发现', security: '合约核验', profiles: '项目资料', worker: '行情采集',
}
function sourceState(name: string, h: any) {
  if (h.stale) return '数据过期'
  if (h.status === 'error') return '采集失败'
  if (name === 'discovery' && h.pages) {
    const gaps = Object.entries(h.failed_pages || {}).map(([chain, page]) => chain + ' 第' + page + '页起缺失')
    return gaps.join(' · ') || Object.values(h.pages).reduce<number>((sum, n) => sum + Number(n), 0) + ' 页已采集'
  }
  if (name === 'tg_quotes' && h.fresh != null) return `有效 ${h.fresh}/${h.total}`
  if (name === 'onchain' && h.quoted != null)
    return `有效 ${h.quoted}/${h.count} · 暂无有效池或报价 ${h.unavailable} · 采集异常 ${h.errors}` + (h.providers?.gecko_http_429 ? ' · 备用源限流' : '')
  if (name === 'security' && h.technical_errors != null)
    return `本轮 ${h.checked} · 接口缺项 ${h.provider_errors} · 执行失败 ${h.technical_errors}`
  return ({ ok: '正常', degraded: '部分可用', idle: '暂无到期任务' } as Record<string,string>)[h.status] || h.status
}
const risks: Record<string, string> = { pass: '筛查通过', review: '需复核', unknown: '待核验', blocked: '已拦截', all: '全部', needs_review: '需核查' }
const sortLabels: Record<SortKey, string> = { period_change: '周期涨幅', price: '现价', volume_24h: '24h成交额', relative_change_percent: '相对强度', hourly_volume_ratio: '近1h放量', depth_impact_percent: '$5k盘口冲击', oi_change_percent: 'OI数量变化', oi_notional: 'OI金额', funding_rate_percent: '费率', liquidity: '流动性', market_cap: '市值', fdv: 'FDV', age_hours: '交易池年龄', updated: '行情更新时间' }
function sortHeader(key: SortKey) {
  if (sortKey.value === key) sortDirection.value = sortDirection.value === 'desc' ? 'asc' : 'desc'
  else { sortKey.value = key; sortDirection.value = key === 'depth_impact_percent' ? 'asc' : 'desc' }
  page.value = 1
}
function sortIcon(key: SortKey): string { return sortKey.value === key ? sortDirection.value === 'desc' ? ' ↓' : ' ↑' : ' ↕' }
const rows = computed(() => {
  if (!dataReady.value) return []
  if (market.value === 'onchain') return payload.value.items || []
  const result = (payload.value.items || []).filter((r: any) =>
    (chain.value === 'all' || r.chain === chain.value) && !r.stale && r.history_available && Number(r.period_change) > 0 &&
    (assetGroup.value !== 'crypto' || !focused.value || (Number(r.relative_change_percent) > 0 &&
      (r.depth_impact_percent == null || Number(r.depth_impact_percent) <= 0.5) &&
      (period.value !== '12h' || Number(r.hourly_volume_ratio) >= 1) &&
      (market.value !== 'futures' || r.oi_change_percent == null || Number(r.oi_change_percent) > 0))))
  const sorted = [...result].sort((a: any, b: any) => {
    const av = a[sortKey.value] == null ? null : Number(a[sortKey.value])
    const bv = b[sortKey.value] == null ? null : Number(b[sortKey.value])
    if (av == null || !Number.isFinite(av)) return bv == null || !Number.isFinite(bv) ? b.period_change - a.period_change : 1
    if (bv == null) return -1
    if (!Number.isFinite(bv)) return -1
    return (sortDirection.value === 'desc' ? bv - av : av - bv) || b.period_change - a.period_change || a.symbol.localeCompare(b.symbol)
  })
  return sorted
})
const visible = computed(() => rows.value.slice((page.value - 1) * 25, page.value * 25).map((r: any, i: number) => ({ ...r, name: r.market === 'onchain' ? r.name : [r.name, r.instrument_label, r.spot_available ? '（' + r.spot_label + '）' : ''].filter(Boolean).join(' · '), display_rank: (page.value - 1) * 25 + i + 1 })))
const emptyReason = computed(() => {
  if (loading.value) return '正在读取行情…'
  if (error.value) return '读取失败，请重试。'
  if (!dataReady.value) return payload.value.warning || '正在等待首批行情。'
  if (!marketStatus.value || marketStatus.value.stale) return '行情源尚未更新，暂时无法确认本期排名。'
  if (!payload.value.coverage?.calculated && payload.value.coverage?.incomplete) return '缺少可比的历史价格，请尝试更短周期。'
  if (focusEnabled.value && payload.value.benchmark_change == null && payload.value.items?.length) return 'BTC / ETH 同期基准不完整，可取消「聚焦主线」查看上涨标的。'
  if (focusEnabled.value && payload.value.items?.length) return '有上涨标的，但没有满足主线条件的结果。可取消「聚焦主线」查看。'
  if (pushed.value) return '本期没有符合条件且可关联到推送记录的标的。'
  return '本期没有符合当前筛选条件的上涨标的。'
})
const chains = computed(() => payload.value.available_chains || [])
let timer: ReturnType<typeof setInterval> | undefined
let serial = 0
let pending: AbortController | undefined
async function fetchData() {
  const request = ++serial
  pending?.abort()
  pending = new AbortController()
  loading.value = true
  error.value = ''
  try {
    const res = await api.get('/crypto/trend', { signal: pending.signal, params: { market: market.value, asset_group: assetGroup.value, period: period.value, risk: risk.value, q: query.value, pushed_only: pushed.value, chain: chain.value, sort_by: market.value === 'onchain' ? sortKey.value : 'period_change', sort_dir: sortDirection.value } })
    if (request === serial) {
      payload.value = res.data
      if (selected.value) selected.value = res.data.items?.find((r: any) => r.id === selected.value.id) ?? null
    }
  } catch (e: any) {
    if (request === serial) {
      selected.value = null
      error.value = e?.response?.data?.detail || '行情请求失败，暂不展示旧榜。'
    }
  } finally { if (request === serial) loading.value = false }
}
watch(market, () => { period.value = market.value === 'onchain' ? '24h' : '12h'; risk.value = 'visible'; chain.value = 'all'; selected.value = null; pushed.value = false; sortKey.value = 'period_change'; sortDirection.value = 'desc' })
const serverSort = computed(() => market.value === 'onchain' ? sortKey.value + sortDirection.value : '')
watch([market, assetGroup, period, risk, pushed, chain, serverSort], () => {
  page.value = 1
  selected.value = null
  payload.value = { items: [], available_chains: chains.value, health: {} }
  fetchData()
})
watch(rows, (current) => { page.value = Math.min(page.value, Math.max(1, Math.ceil(current.length / 25))) })
function refreshVisible() {
  if (!document.hidden && !loading.value) fetchData()
}
onMounted(() => {
  fetchData()
  timer = setInterval(refreshVisible, 60000)
  document.addEventListener('visibilitychange', refreshVisible)
})
onUnmounted(() => {
  serial++
  pending?.abort()
  if (timer) clearInterval(timer)
  document.removeEventListener('visibilitychange', refreshVisible)
})
function money(v: any): string {
  if (v === null || v === undefined) return '—'
  const n = Number(v)
  return Math.abs(n) >= 1e9 ? '$' + (n / 1e9).toFixed(2) + 'B' : Math.abs(n) >= 1e6 ? '$' + (n / 1e6).toFixed(2) + 'M' : '$' + n.toLocaleString('en-US', { maximumSignificantDigits: 7 })
}
function pct(v: any): string { return v === null || v === undefined ? '—' : (v >= 0 ? '+' : '') + Number(v).toFixed(2) + '%' }
function ratio(v: any): string { return v === null || v === undefined ? '—' : Number(v).toFixed(2) + '×' }
function timeText(v: any): string { return v ? new Date(Number(v) * 1000).toLocaleString('zh-CN', { hour12: false }) : '—' }
function ageText(v: any): string {
  if (v == null || !Number.isFinite(Number(v))) return '—'
  const hours = Number(v)
  return hours < 24 ? hours.toFixed(1) + '小时' : (hours / 24).toFixed(1) + '天'
}
function url(r: any): string {
  return r.market === 'onchain' ? 'https://dexscreener.com/' + encodeURIComponent(r.chain) + '/' + encodeURIComponent(r.pair || r.address)
    : r.market === 'futures' ? 'https://www.binance.com/en/futures/' + encodeURIComponent(r.symbol)
    : 'https://www.binance.com/en/trade/' + encodeURIComponent(r.symbol.replace(/USDT$/, '_USDT'))
}
</script>

<template>
  <section class="crypto-view">
    <header class="intro">
      <h2>Crypto Trend</h2>
      <span v-if="marketStatus" :class="{bad: marketStatus.stale || marketStatus.status !== 'ok'}">
        {{ marketStatus.stale ? '行情过期' : marketStatus.status === 'ok' ? '行情更新' : '部分数据异常' }} · {{ timeText(marketStatus.updated) }}
      </span>
      <router-link to="/trend">股票 Trend ↗</router-link>
    </header>
    <div class="controls">
      <div class="segments"><button v-for="m in (['spot', 'futures', 'onchain'] as Market[])" :key="m" :class="{ active: market === m }" @click="market = m">{{ { spot: '币安现货', futures: '币安合约', onchain: '链上' }[m] }}</button></div>
      <div class="segments period"><button v-for="p in periods" :key="p" :class="{ active: period === p }" @click="period = p">{{ labels[p] }}</button></div>
      <select v-if="market !== 'onchain'" v-model="assetGroup"><option value="crypto">加密资产</option><option value="securities">股票 / ETF</option><option value="macro">商品 / 汇率</option><option value="all">全部资产</option></select>
      <button @click="fetchData" :disabled="loading">{{ loading ? '读取中…' : '刷新' }}</button>
    </div>
    <div v-if="error" role="alert" class="error">{{ error }}</div>
    <div class="filters">
      <template v-if="market === 'onchain'"><button :class="{ active: risk === 'visible' }" @click="risk = 'visible'">直接呈现</button><button :class="{ active: risk === 'blocked' }" @click="risk = 'blocked'">已明确拦截</button><select v-model="chain"><option value="all">全部链</option><option v-for="c in chains" :key="c">{{ c }}</option></select></template>
      <input v-model="query" placeholder="代码 / 名称 / 合约地址" @keyup.enter="page = 1; fetchData()" aria-label="搜索代码或合约" />
      <button @click="page = 1; fetchData()">搜索</button><label v-if="market !== 'onchain' && assetGroup === 'crypto'"><input type="checkbox" v-model="focused" @change="page = 1" />聚焦主线</label><label><input type="checkbox" v-model="pushed" />仅看曾推送</label>
    </div>
    <div class="summary" v-if="dataReady">
      <strong>{{ rows.length }} 个标的</strong>
      <template v-if="market === 'onchain'">
        <span>共 {{ payload.matching_count }} 个符合 · 最多 {{ payload.display_limit }} 个</span>
        <span>{{ labels[period] }}涨幅 ≥ {{ payload.rise_threshold_pct }}%</span>
        <span v-if="risk === 'visible'">流动性 ≥ {{ money(payload.quality_thresholds?.liquidity) }} · 24h 成交额 ≥ {{ money(payload.quality_thresholds?.volume_24h) }}</span>
        <span class="caution">未拦截不代表可卖出</span>
      </template>
      <template v-else>
        <span>可比 {{ payload.coverage?.calculated ?? 0 }} 个</span>
        <span v-if="assetGroup === 'crypto'">BTC / ETH 等权 {{ pct(payload.benchmark_change) }}</span>
        <span v-if="focusEnabled">主线筛选中 · 上涨 {{ payload.items.length }} 个</span>
      </template>
      <span>{{ sortLabels[sortKey] }} {{ sortDirection === 'desc' ? '↓' : '↑' }}</span>
    </div>
    <details v-if="dataReady" class="method">
      <summary>筛选口径与数据状态</summary>
      <p>{{ payload.warning }}</p>
      <template v-if="market === 'onchain'">
        <p>24 小时涨幅用上一完整小时起点及一天前的同池价格比较，取各截止点前一小时内的最后一笔观测。其他周期按最近采样回溯。超过 1000% 的异常涨幅不入榜。</p>
        <p>{{ chain === 'all' ? '全库' : chain + ' 链' }}拦截记录 {{ payload.inventory_counts?.blocked || 0 }} 个。点击合约筛查状态可查看证据。未核验和需复核标的可能存在卖出限制。</p>
      </template>
      <p v-else>聚焦主线要求同期跑赢 BTC / ETH 等权涨幅，12 小时榜另要求上个完整小时的成交额达到此前最多 14 天的小时中位数。盘口冲击有数据时须 ≤ 0.5%，合约持仓量有可比数据时须增长。缺失指标显示为 —，不代表已达标。股票、ETF 和其他传统资产不使用这些条件。</p>
      <p>历史不足 {{ payload.coverage?.incomplete ?? 0 }} 个 · 过期 {{ payload.coverage?.stale ?? 0 }} 个 · 价格无效 {{ payload.coverage?.invalid_price ?? 0 }} 个</p>
      <div class="status-row"><span v-for="(h, name) in payload.health" :key="name" :class="{ bad: h.stale || h.status !== 'ok' }">{{ statusNames[name] || name }} · {{ sourceState(String(name), h) }} · {{ timeText(h.updated) }}</span></div>
    </details>
    <p v-if="dataReady && market === 'onchain' && !payload.project_mapping_ready" class="caution">跨链映射暂不可用，当前按合约分别展示。</p>
      <div class="table-scroll"><table><thead><tr><th>#</th><th>标的 / 身份</th><th v-if="market === 'onchain'">项目 / 叙事</th><th><button class="sort-header" @click="sortHeader('price')">现价{{ sortIcon('price') }}</button></th><th><button class="sort-header" @click="sortHeader('period_change')">{{ labels[period] }}涨幅{{ sortIcon('period_change') }}</button></th><th><button class="sort-header" @click="sortHeader('volume_24h')">24h成交额{{ sortIcon('volume_24h') }}</button></th><template v-if="market !== 'onchain'"><th><button class="sort-header" @click="sortHeader('relative_change_percent')">相对强度{{ sortIcon('relative_change_percent') }}</button></th><th><button class="sort-header" @click="sortHeader('hourly_volume_ratio')">近1h放量{{ sortIcon('hourly_volume_ratio') }}</button></th><th><button class="sort-header" @click="sortHeader('depth_impact_percent')">$5k盘口冲击{{ sortIcon('depth_impact_percent') }}</button></th></template><template v-if="market === 'futures'"><th><button class="sort-header" @click="sortHeader('oi_change_percent')">OI数量变化{{ sortIcon('oi_change_percent') }}</button></th><th><button class="sort-header" @click="sortHeader('oi_notional')">OI金额{{ sortIcon('oi_notional') }}</button></th><th><button class="sort-header" @click="sortHeader('funding_rate_percent')">费率{{ sortIcon('funding_rate_percent') }}</button></th></template><template v-if="market === 'onchain'"><th><button class="sort-header" @click="sortHeader('liquidity')">流动性{{ sortIcon('liquidity') }}</button></th><th><button class="sort-header" @click="sortHeader('market_cap')">市值{{ sortIcon('market_cap') }}</button> / <button class="sort-header" @click="sortHeader('fdv')">FDV{{ sortIcon('fdv') }}</button></th><th><button class="sort-header" @click="sortHeader('age_hours')">交易池年龄{{ sortIcon('age_hours') }}</button></th><th>合约筛查</th></template><th><template v-if="market !== 'onchain'">告警 / </template><button class="sort-header" @click="sortHeader('updated')">更新时间{{ sortIcon('updated') }}</button></th></tr></thead>
      <tbody><tr v-for="r in visible" :key="r.id"><td>{{ r.display_rank ?? '—' }}</td><td><a :href="url(r)" target="_blank" rel="noopener noreferrer">{{ r.symbol }} ↗</a><small>{{ r.name }}</small><template v-if="r.address"><small>{{ r.chain }} · {{ r.dex }}</small><code :title="r.address">{{ r.address }}</code><small v-if="r.linked_contracts?.length">同项目 {{ r.linked_contracts.length }} 链／合约（CoinGecko 地址映射）：<span v-for="(member, index) in r.linked_contracts" :key="member.chain + member.address">{{ index ? ' · ' : '' }}{{ member.chain }} {{ risks[member.status] }}</span></small><small class="bad" v-else-if="r.same_name_count > 1">同名 {{ r.same_name_count }} 个合约，身份未证实，请核对 CA</small></template></td><td v-if="market === 'onchain'" class="story"><div>{{ r.narrative || '暂无项目简介' }}</div><small>{{ r.narrative_source || '尚无叙事资料' }} · {{ r.profile_source || '链接未经官方核验' }}</small><div class="story-links"><a v-if="r.website" :href="r.website" target="_blank" rel="noopener noreferrer">网站 ↗</a><a v-if="r.twitter" :href="r.twitter" target="_blank" rel="noopener noreferrer">X ↗</a><span v-if="!r.website && !r.twitter">暂无网站 / X 线索</span></div></td><td>{{ money(r.price) }}<small v-if="r.stale" class="bad">价格已过期</small></td><td :class="r.period_change >= 0 ? 'up' : 'down'">{{ pct(r.period_change) }}<small v-if="!r.history_available">未满周期 / 历史缺失</small><small v-else :title="timeText(r.baseline_at)">{{ r.return_source === 'fixed_hour_history' ? '固定小时快照 · ' + timeText(r.snapshot_at) : r.return_source === 'DexScreener 24h' ? '供应商24h口径' : '小时级历史基准' }}</small></td><td>{{ money(r.volume_24h) }}</td><template v-if="market !== 'onchain'"><td :class="r.relative_change_percent == null ? '' : r.relative_change_percent >= 0 ? 'up' : 'down'">{{ pct(r.relative_change_percent).replace('%','') }}<small>{{ r.relative_change_percent == null ? '暂无可比基准' : '相对 BTC / ETH · 百分点' }}</small></td><td>{{ ratio(r.hourly_volume_ratio) }}<small>对比此前最多 14 天小时中位数</small></td><td>{{ r.depth_impact_percent == null ? '—' : Number(r.depth_impact_percent).toFixed(2) + '%' }}<small>{{ market === 'spot' ? '现货买入' : '永续卖出' }} · 100档</small></td></template>
      <template v-if="market === 'futures'"><td>{{ pct(r.oi_change_percent) }}<small :title="timeText(r.oi_asof)">{{ r.oi_status === 'stale' ? '持仓过期' : r.oi_change_percent != null ? '持仓量 · 2h 采样' : '持仓窗口不完整' }}</small></td><td>{{ money(r.oi_notional) }}</td><td>{{ r.funding_rate_percent == null ? '—' : Number(r.funding_rate_percent).toFixed(4) + '%' }}<small>/ {{ r.funding_interval_hours }}h</small></td></template>
      <template v-if="market === 'onchain'"><td>{{ money(r.liquidity) }}</td><td>{{ money(r.market_cap) }}<small>FDV {{ money(r.fdv) }}</small></td><td>{{ ageText(r.age_hours) }}<small :title="r.pair_created_at">{{ r.age_source || '交易池口径' }} · 非合约年龄</small></td><td><button class="risk" :class="r.security.status" @click="selected = r">{{ risks[r.security.status] }} ⓘ</button><small>{{ timeText(r.security.checked_at) }}</small></td></template>
      <td>{{ r.market === 'onchain' ? r.has_alert ? '本轮统计有推送记录' : '暂无可核实的推送记录' : r.has_alert ? '曾推送' : '无推送记录' }}<small>{{ r.alert_note }}</small><small v-if="r.last_alert_at">告警 {{ timeText(r.last_alert_at) }}</small><small>行情 {{ timeText(r.updated) }}</small></td></tr>
      <tr v-if="!visible.length"><td colspan="15" class="empty">{{ emptyReason }}</td></tr></tbody></table></div>
    <div v-if="rows.length > 25" class="pager"><button :disabled="page <= 1" @click="page--">上一页</button><span>{{ page }} / {{ Math.max(1, Math.ceil(rows.length / 25)) }}</span><button :disabled="page * 25 >= rows.length" @click="page++">下一页</button></div>
    <div v-if="selected" class="overlay" @click.self="selected = null"><section class="detail" role="dialog" aria-modal="true" aria-label="合约风险证据"><button class="close" @click="selected = null">关闭 ×</button><h3>{{ selected.symbol }} · {{ selected.security.label }}</h3><p>{{ selected.chain }}</p><code>{{ selected.address }}</code><p>定价/检测池：<code>{{ selected.pair }}</code></p><p>检测时间：{{ timeText(selected.security.checked_at) }}；有效至 {{ timeText(selected.security.expires_at) }}</p><ul><li v-for="reason in selected.security.reasons" :key="reason">{{ reason }}</li></ul><p>持有人卖出样本：成功 {{ selected.security.holder_successful ?? '未知' }} / 失败 {{ selected.security.holder_failed ?? '未知' }}</p><p>买税 {{ selected.security.buy_tax_percent ?? '未知' }}% · 卖税 {{ selected.security.sell_tax_percent ?? '未知' }}%</p><p>{{ selected.security.identity }}</p><p>{{ selected.security.coverage }}</p><p class="notice">{{ selected.security.limitations }}。管理员可在检测后更改条件；一次模拟成功不能保证所有钱包或金额都能卖出。</p><a href="https://docs.honeypot.is/ishoneypot" target="_blank" rel="noopener noreferrer">检测口径说明 ↗</a></section></div>
  </section>
</template>

<style scoped>
.crypto-view{color:var(--text);max-width:1600px}.intro{display:flex;align-items:center;justify-content:space-between;margin-bottom:24px}.intro h2{font-size:26px;margin:0 0 8px}.intro p,.count{color:#787873;font-size:13px}.inventory{font-size:12px;color:#6c7069;margin:8px 0 14px}.inventory summary{cursor:pointer}.inventory p{margin:6px 0}.controls,.filters,.segments,.pager{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.controls{margin-bottom:16px;gap:20px}button,select,input{font:inherit;font-size:13px;border:1px solid #ddded8;background:#fff;padding:8px 12px;border-radius:7px}button{cursor:pointer}button:disabled{opacity:.45;cursor:default}button.active{background:#222b25;color:white;border-color:#222b25}.period button.active{background:#edf1ec;color:#24332a;border-color:#b6c4b5}.filters{margin:18px 0}.filters label{font-size:13px;display:flex;align-items:center;gap:5px}.status-row{display:flex;flex-wrap:wrap;gap:8px;font-size:11px;color:#60715e}.status-row span{background:#f1f4ef;border-radius:5px;padding:6px}.notice{font-size:12px;line-height:1.7;padding:12px;background:#f6f4ed;border-radius:7px;margin-top:12px;color:#71664c}.error{padding:12px;background:#fff0ef;color:#a53731}.table-scroll{overflow-x:auto;border:1px solid #e4e5df;border-radius:9px}table{width:100%;border-collapse:collapse;font-size:13px;white-space:nowrap}th{text-align:left;background:#f5f6f2;color:#73756c;font-size:12px;font-weight:500;padding:13px}.sort-header{border:0;background:transparent;padding:0;color:inherit;font-size:inherit;font-weight:inherit;white-space:nowrap}.sort-header:hover{color:#24533c;text-decoration:underline}.sort-header:focus-visible{outline:2px solid #24533c;outline-offset:3px}td{border-top:1px solid #eee;padding:13px;vertical-align:top}td.story{min-width:230px;max-width:290px;white-space:normal;line-height:1.5}.story-links{display:flex;gap:12px;margin-top:7px;font-size:12px}.story-links span{color:#85877e}small{display:block;font-size:11px;color:#85877e;margin-top:5px}code{font-size:10px;display:block;max-width:230px;overflow:hidden;text-overflow:ellipsis;margin-top:5px}a{color:#24533c;text-decoration:none;font-weight:600}.up{color:#258158}.down,.bad{color:#b84742!important}.risk{padding:5px 8px;font-size:12px}.risk.pass{color:#2e7851;background:#edf7ed}.risk.blocked{color:#ad3131;background:#fff0ef}.risk.review{color:#986300;background:#fff7e6}.empty{text-align:center;padding:45px 20px;color:#797c73;white-space:normal}.pager{justify-content:flex-end;margin-top:15px;font-size:12px}.overlay{position:fixed;inset:0;background:#0005;z-index:100;display:flex;align-items:center;justify-content:center;padding:20px}.detail{background:white;border-radius:12px;padding:28px;width:620px;max-height:85vh;overflow:auto;line-height:1.6}.detail code{max-width:100%;word-break:break-all;white-space:normal}.close{float:right}.detail li{margin-bottom:7px;font-size:13px}@media(max-width:700px){.intro{align-items:flex-start}.intro h2{font-size:21px}.controls{gap:10px}.detail{padding:18px}td,th{padding:10px}}

.intro{justify-content:flex-start;gap:14px;flex-wrap:wrap;color:var(--text-secondary);font-size:12px;margin-bottom:18px}
.intro h2{margin:0;color:var(--text)}
.intro a{margin-left:auto;color:var(--accent)}
.controls,.filters{margin:0 0 12px;gap:10px}
.segments{gap:3px;padding:3px;background:var(--bg-hover);border-radius:9px}
.segments button{background:transparent;border:0;color:var(--text-secondary);min-height:32px}
button.active{background:var(--accent);color:white}
.period button.active{background:white;color:var(--accent);box-shadow:0 1px 3px #1d36211a}
.summary{display:flex;align-items:baseline;flex-wrap:wrap;gap:8px 16px;font-size:13px;color:var(--text-secondary);border-top:1px solid var(--border);padding:15px 0 8px}
.summary strong{font-size:17px;color:var(--text)}
.summary span:last-child{margin-left:auto}
.caution{font-size:12px;color:#93571e}
.method{font-size:12px;color:var(--text-secondary);margin-bottom:14px;line-height:1.7}
.method p{margin:6px 0}
.method summary{cursor:pointer;color:var(--accent)}
.table-scroll{background:white;border-color:var(--border)}
table{font-variant-numeric:tabular-nums}
th{color:var(--text-secondary);background:var(--bg-hover)}
td:nth-child(2),th:nth-child(2){position:sticky;left:0;min-width:158px;width:174px;max-width:210px;white-space:normal;overflow-wrap:anywhere}
th:nth-child(2){white-space:nowrap}
td:nth-child(2) code{white-space:nowrap;overflow-wrap:normal;max-width:148px;user-select:all}
td.story{overflow-wrap:anywhere}
td:not(:nth-child(2)):not(.story) small{white-space:normal;max-width:145px;line-height:1.45}
td:nth-child(2){background:white}
td.story{min-width:220px}
tbody tr:hover td{background:var(--bg)}
@media(max-width:700px){
.intro h2{font-size:21px}.intro span{order:3;flex-basis:100%}
.filters input{width:170px}.summary span:last-child{margin-left:0}
td:nth-child(2),th:nth-child(2){width:126px;max-width:126px;min-width:118px}
td:nth-child(2) code{max-width:102px}td.story{min-width:175px}
}
</style>
