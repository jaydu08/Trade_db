<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import api from '../api'
import QuantSignals from '../components/QuantSignals.vue'

const payload = ref<any>({})
const loading = ref(false)
const quantPanel = ref<InstanceType<typeof QuantSignals> | null>(null)
const error = ref('')
const category = ref('全部')
const commodityWindow = ref<'3d' | '7d' | '30d'>('7d')
const globalGroup = ref('全部')
const globalSort = ref('1d')
const ascending = ref(false)
const section = ref('pulse')
const sections = [
  ['pulse', '市场状态', '状态'], ['rates', '利率美元', '利率'], ['indices', '指数 ETF', '指数'],
  ['activity', '成交情绪', '成交'], ['commodities', '商品期货', '期货'], ['leaders', '商品趋势', '趋势榜'],
]
const periods = [['1d', '当日'], ['3d', '3日'], ['7d', '7日'], ['30d', '30日']]
const macroOrder = ['DFEDTARU', 'DGS2', 'DGS10', 'DFII10', 'T10YIE', 'DTWEXBGS']
const futureOrder = ['CL', 'OIL', 'GC', 'SI', 'HG']
const stockRows = computed<any[]>(() => ['CN', 'HK'].map(market => ({ market, ...payload.value.stock_activity?.find((r: any) => r.market === market) })))
const macroRows = computed(() => macroOrder.map(id => payload.value.macro?.find((r: any) => r.id === id)).filter(Boolean))
const futureRows = computed(() => futureOrder.map(id => payload.value.futures?.find((r: any) => r.id === id)).filter(Boolean))
const categories = computed(() => ['全部', ...new Set<string>((payload.value.movers || []).map((r: any) => r.category).filter(Boolean))])
const movers = computed(() => (payload.value.movers || []).filter((r: any) => category.value === '全部' || r.category === category.value))
const globalGroups = computed(() => ['全部', ...new Set<string>((payload.value.global_assets || []).map((r: any) => r.group).filter(Boolean))])
const commodityTrendRows = computed(() => (payload.value.commodity_trends?.[commodityWindow.value] || []).slice(0, 20))
const sourceErrors = computed(() => Object.keys(payload.value.errors || {}))
const globalRows = computed(() => (payload.value.global_assets || [])
  .filter((r: any) => globalGroup.value === '全部' || r.group === globalGroup.value)
  .sort((a: any, b: any) => {
    const x = a.changes?.[globalSort.value], y = b.changes?.[globalSort.value]
    if (stale(a) !== stale(b)) return stale(a) ? 1 : -1
    if (!finite(x) || !finite(y)) return Number(finite(y)) - Number(finite(x))
    return ascending.value ? Number(x) - Number(y) : Number(y) - Number(x)
  }))
const curve = computed(() => {
  const ten = macroRows.value.find(r => r.id === 'DGS10')
  const two = macroRows.value.find(r => r.id === 'DGS2')
  if (!ten?.asof || ten.asof !== two?.asof || !finite(ten.value) || !finite(two.value)
      || ten.unit !== '%' || two.unit !== '%' || stale(ten) || stale(two)) return null
  return { value: Number(ten.value) - Number(two.value), day: ten.asof }
})

let timer: ReturnType<typeof setInterval> | undefined
let serial = 0
let lastCheck = 0
let controller: AbortController | undefined
const serverTime = ref(Date.now())

async function fetchData() {
  const request = ++serial
  controller?.abort()
  controller = new AbortController()
  loading.value = true
  try {
    const response = await api.get('/macro/dashboard', { signal: controller.signal })
    if (request !== serial) return
    payload.value = response.data
    error.value = ''
    lastCheck = Date.now()
    serverTime.value = finite(payload.value.asof) ? Number(payload.value.asof) * 1000 : lastCheck
    if (!categories.value.includes(category.value)) category.value = '全部'
    if (!globalGroups.value.includes(globalGroup.value)) globalGroup.value = '全部'
    updateSection()
  } catch (e: any) {
    if (request === serial) error.value = e?.response?.data?.detail || '宏观数据读取失败，请核对现有数据的观测日期。'
  } finally { if (request === serial) loading.value = false }
}

function updateSection() {
  const current = sections.filter(([id]) => (document.getElementById(id)?.getBoundingClientRect().top ?? Infinity) <= 72)
  section.value = current[current.length - 1]?.[0] || 'pulse'
  if (window.scrollY > 0 && window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 2) section.value = 'leaders'
}
function pollVisible() {
  if (!document.hidden && !loading.value && Date.now() - lastCheck >= 55000) fetchData()
}
onMounted(() => {
  fetchData()
  timer = setInterval(pollVisible, 60000)
  document.addEventListener('visibilitychange', pollVisible)
  window.addEventListener('scroll', updateSection, { passive: true })
})
onUnmounted(() => {
  serial++
  controller?.abort()
  if (timer) clearInterval(timer)
  document.removeEventListener('visibilitychange', pollVisible)
  window.removeEventListener('scroll', updateSection)
})

async function refreshPage() {
  await fetchData()
  quantPanel.value?.checkUpdates()
}
function sortBy(d: string) {
  ascending.value = globalSort.value === d && !ascending.value
  globalSort.value = d
}

function finite(v: unknown) {
  return (typeof v === 'number' || (typeof v === 'string' && v.trim() !== '')) && Number.isFinite(Number(v))
}
function number(v: unknown, digits = 2) {
  return finite(v) ? Number(v).toLocaleString('en-US', { maximumFractionDigits: digits }) : '—'
}
function signed(v: unknown, suffix = '', digits = 2) {
  if (!finite(v)) return '—'
  const n = Number(v)
  return (n > 0 ? '+' : '') + n.toFixed(digits) + suffix
}
function direction(v: unknown) { return !finite(v) || Number(v) === 0 ? '' : Number(v) > 0 ? 'up' : 'down' }
function stale(row: any) {
  return Boolean(!row?.asof || row.stale || row.observation_stale || row.quality === 'stale'
    || row.collection_quality === 'stale' || (row.expected_observation_date && row.asof < row.expected_observation_date))
}
function delayed(r: any) {
  const stamp = Date.parse(r.asof)
  return stale(r) || !Number.isFinite(stamp) || stamp > serverTime.value + 300000 || serverTime.value - stamp > 7200000
}
function timeText(seconds: any) {
  return finite(seconds) && Number(seconds) > 0 ? new Date(Number(seconds) * 1000).toLocaleString('zh-CN',
    { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false, timeZone: 'Asia/Shanghai' }) : '时间待确认'
}
function asofText(value: string) { return value ? value.replace('T', ' ').slice(0, 19) : '—' }
function money(value: any, unit = 'USD') {
  if (!finite(value)) return '—'
  const label = unit === 'CNY' ? '人民币' : unit === 'HKD' ? '港元' : unit === 'USD' ? '美元' : unit
  return number(Number(value) / 1e8, 1) + ' 亿' + label
}
function sentimentName(value: number) {
  if (!finite(value)) return ''
  if (value < 25) return '极度恐惧'
  if (value < 45) return '恐惧'
  if (value <= 55) return '中性'
  if (value <= 75) return '贪婪'
  return '极度贪婪'
}
</script>

<template>
  <div class="macro-page">
    <header class="heading">
      <h1>宏观与大宗</h1>
      <div class="refresh">
        <span>检查时间为北京时间</span>
        <button @click="refreshPage" :disabled="loading">{{ loading ? '读取中…' : '刷新页面' }}</button>
      </div>
    </header>
    <nav class="jump" aria-label="宏观页面导航">
      <a v-for="[id, name, short] in sections" :key="id" :href="'#' + id" :aria-label="name" :aria-current="section === id ? 'location' : undefined">
        <span>{{ name }}</span><span class="short">{{ short }}</span>
      </a>
    </nav>
    <p v-if="error" class="error" role="alert">{{ error }}</p>
    <p v-if="sourceErrors.length" class="error" role="status">{{ sourceErrors.join('、') }} 更新失败。保留上次成功记录，请核对观测日期。</p>

    <section id="pulse" aria-label="市场状态">
      <QuantSignals v-if="payload.quant || !error" ref="quantPanel" :payload="payload.quant" @updated="fetchData" />
    </section>
    <section id="rates">
      <div class="section-head">
        <h2>利率与美元</h2>
        <span>FRED / 美联储 / 美国财政部 · 检查 {{ timeText(payload.macro_checked_at) }}</span>
      </div>
      <div class="card-grid">
        <a v-for="r in macroRows" :key="r.id" class="metric-card" :href="r.url" target="_blank" rel="noopener noreferrer">
          <div class="card-top"><span>{{ r.name }}</span><span :class="{ delayed: stale(r) }">{{ stale(r) ? '待更新' : r.id }}</span></div>
          <strong>{{ number(r.value, r.id === 'DTWEXBGS' ? 2 : 3) }} <em>{{ finite(r.value) ? r.unit : '' }}</em></strong>
          <div class="card-foot">
            <span v-if="stale(r) || r.eligible_for_daily_change === false">{{ r.expected_observation_date ? '应至 ' + r.expected_observation_date : '变化待确认' }}</span>
            <span v-else :class="direction(r.change)">{{ signed(r.change, r.unit === '%' ? ' 个百分点' : ' 点', 3) }}</span>
            <span>{{ r.asof ? '截至 ' + r.asof : '日期未知' }}</span>
          </div>
          <small v-if="!stale(r) && r.yield_windows && (r.yield_windows['7'] || r.yield_windows['30'])">
            7 日 {{ signed(r.yield_windows['7']?.change_bp, ' bp', 0) }} · 30 日 {{ signed(r.yield_windows['30']?.change_bp, ' bp', 0) }}
          </small>
        </a>
        <div v-if="!macroRows.length" class="empty-card">暂无可用宏观观测。</div>
      </div>
      <div class="context-line">
        <span>10Y − 2Y 利差 <b>{{ curve ? signed(curve.value, ' 个百分点', 3) : '—' }}</b>
          {{ curve ? ' · ' + curve.day : ' · 缺少同日有效观测' }}</span>
        <span>10Y 盈亏平衡通胀率为名义收益率与实际收益率之差。</span>
        <a href="https://www.cmegroup.com/fedwatch" target="_blank" rel="noopener noreferrer">CME FedWatch ↗</a>
      </div>
    </section>

    <section id="indices">
      <div class="section-head"><h2>全球方向性指数与 ETF</h2><span>日线收盘 · 检查 {{ timeText(payload.global_assets_checked_at) }}</span></div>
      <div class="filter-row">
        <button v-for="g in globalGroups" :key="g" :aria-pressed="globalGroup === g" @click="globalGroup = g">{{ g }}</button>
        <select v-model="globalSort" aria-label="ETF 排序周期" @change="ascending = false">
          <option v-for="[period, label] in periods" :key="period" :value="period">按{{ label }}涨跌排序</option>
        </select>
      </div>
      <div class="table-scroll" tabindex="0" role="region" aria-label="指数和 ETF 涨跌幅">
        <table>
          <thead><tr>
            <th>方向</th><th>标的</th><th>最新收盘</th>
            <th v-for="[d,label] in periods" :key="d" :aria-sort="globalSort === d ? ascending ? 'ascending' : 'descending' : 'none'">
              <button class="sort" @click="sortBy(d)">{{ label }} {{ globalSort === d ? ascending ? '↑' : '↓' : '↕' }}</button>
            </th>
            <th>交易日</th><th>上市地 / 币种</th><th>类型</th>
          </tr></thead>
          <tbody>
            <tr v-for="r in globalRows" :key="r.id" :class="{ lagged: stale(r) }">
              <td><strong>{{ r.name }}</strong><small v-if="stale(r)"> 待更新</small></td>
              <td><a :href="r.url" target="_blank" rel="noopener noreferrer">{{ r.symbol || r.id }} ↗</a></td>
              <td>{{ number(r.value, 3) }}</td>
              <td v-for="[d] in periods" :key="d" :class="[stale(r) ? '' : direction(r.changes?.[d]), { sorted: d === globalSort }]">{{ signed(r.changes?.[d], '%') }}</td>
              <td>{{ r.asof || '—' }}</td><td>{{ r.listing_market || '—' }} / {{ r.currency || '—' }}</td><td>{{ r.kind }}</td>
            </tr>
            <tr v-if="!globalRows.length"><td colspan="10" class="empty-row">该组暂无指数与 ETF 日线。</td></tr>
          </tbody>
        </table>
      </div>
      <details class="source-note">
        <summary>交易日与收益口径 · 延迟品种排在末尾</summary>
        <p>当日涨跌比较最近两次可用收盘价，3 / 7 / 30 日按自然日回溯。各市场交易时间和币种不同，跨市场 ETF 还受汇率与跟踪误差影响。采用未复权收盘价，不含分红。来源包括新浪、AkShare 和腾讯日线。</p>
      </details>
    </section>

    <section id="activity">
      <div class="section-head"><h2>A/H 股成交活跃度</h2><span>股票行情覆盖池 · 每个交易日收盘后更新</span></div>
      <div class="card-grid">
        <div v-for="r in stockRows" :key="r.market" class="metric-card">
          <div class="card-top"><span>{{ r.market === 'CN' ? 'A 股' : '港股' }}覆盖池成交额</span><span>{{ r.day }}</span></div>
          <template v-if="r.day">
            <strong>{{ money(r.amount, r.unit) }}</strong>
            <div class="card-foot">
              <span>近 5 个记录日中位数 {{ r.baseline_5d ? money(r.baseline_5d, r.unit) : '积累中' }}</span>
              <span :class="direction(r.vs_baseline_pct)">{{ signed(r.vs_baseline_pct, '%', 1) }}</span>
            </div>
            <div class="mini-history">覆盖 {{ number(r.traded, 0) }} 只成交股票 · {{ asofText(r.asof) }}</div>
          </template>
          <p v-else>等待盘后采集</p>
        </div>
      </div>
      <details class="source-note">
        <summary>覆盖池口径</summary>
        <p>数据取自盘后 TG 榜单的原始行情覆盖池，与交易所全市场统计范围不同。两地分别比较，行情覆盖不足时跳过该日。</p>
      </details>
      <div class="section-head"><h2>加密市场成交与情绪</h2><span>成交额滚动 24 小时 · 情绪按日更新</span></div>
      <div class="card-grid">
        <a v-for="r in payload.crypto_activity || []" :key="r.id" class="metric-card" :href="r.url" target="_blank" rel="noopener noreferrer">
          <div class="card-top">
            <span>{{ r.name }}</span>
            <span v-if="!r.checked_at || serverTime / 1000 - r.checked_at > (r.id === 'sentiment' ? 86400 : 10800)" class="delayed">待更新 · {{ timeText(r.checked_at) }}</span>
            <span v-else>{{ timeText(r.checked_at) }}</span>
          </div>
          <strong v-if="r.id === 'sentiment'">{{ number(r.value, 0) }} <em v-if="finite(r.value)">/ 100 · {{ sentimentName(r.value) }}</em></strong>
          <strong v-else>{{ money(r.value) }}</strong>
          <div class="card-foot">
            <span v-if="r.id === 'dex'">较前一 24h {{ signed(r.vs_previous_pct, '%', 1) }}</span>
            <span v-else-if="r.id === 'sentiment'">昨日 {{ r.previous ?? '—' }}</span>
            <span v-else>近 7 日基线 {{ r.baseline_7d ? money(r.baseline_7d) : '积累中' }}</span>
            <span v-if="r.pairs">{{ r.pairs }} 个交易对</span>
          </div>
        </a>
        <div v-if="!payload.crypto_activity?.length" class="empty-card">等待加密市场数据。</div>
      </div>
      <details class="source-note">
        <summary>成交额与情绪来源</summary>
        <p>CEX 仅统计币安活跃 USDT 现货与 USDT 本位永续合约的计价币成交额，两者单列。DEX 采用 DefiLlama 全链现货成交额，不含永续。<a href="https://alternative.me/crypto/fear-and-greed-index/" target="_blank" rel="noopener noreferrer">Alternative.me</a> 的恐惧贪婪指数主要反映比特币市场情绪。</p>
      </details>
    </section>

    <section id="commodities">
      <div class="section-head"><h2>外盘商品期货</h2><span>检查 {{ timeText(payload.futures_checked_at) }} · 报价可能延迟</span></div>
      <div class="card-grid">
        <a v-for="r in futureRows" :key="r.id" class="metric-card" :href="r.url" target="_blank" rel="noopener noreferrer">
          <div class="card-top"><span>{{ r.name }}</span><span :class="{ delayed: delayed(r) }">{{ delayed(r) ? '已收盘 / 延迟' : r.id }}</span></div>
          <strong>{{ number(r.value, 3) }} <em>{{ r.unit }}</em></strong>
          <div class="card-foot">
            <span v-if="delayed(r) || r.eligible_for_daily_change === false">变化待确认</span>
            <span v-else :class="direction(r.change_pct)">{{ signed(r.change_pct, '%') }}</span>
            <span>{{ asofText(r.asof) }}</span>
          </div>
        </a>
        <div v-if="!futureRows.length" class="empty-card">暂无可用外盘报价。</div>
      </div>
      <details class="source-note">
        <summary>报价与延迟说明</summary>
        <p>WTI、Brent、COMEX 金银铜采用供应商滚动报价。报价超过两小时或时间未知时只保留最后价格与观测时间。</p>
      </details>
      <div class="section-head movers-head">
        <div><h2>国内商品异动</h2><span>主力合约开盘至收盘涨跌 · 记录日 {{ payload.mover_date || '—' }}</span></div>
        <select v-model="category" aria-label="筛选商品板块"><option v-for="c in categories" :key="c">{{ c }}</option></select>
      </div>
      <div class="table-scroll" tabindex="0" role="region" aria-label="国内商品异动">
        <table>
          <thead><tr><th>商品</th><th>板块</th><th>主力合约</th><th>记录价格</th><th>当日涨跌</th><th>来源</th></tr></thead>
          <tbody>
            <tr v-for="r in movers" :key="r.symbol">
              <td><strong>{{ r.name }}</strong></td><td>{{ r.category }}</td><td>{{ r.symbol }}</td><td>{{ number(r.price, 3) }}</td>
              <td :class="direction(r.change_pct)">{{ signed(r.change_pct, '%') }}</td><td>{{ r.from_daily_monitor ? '大宗日报' : '趋势池日线' }}</td>
            </tr>
            <tr v-if="!movers.length"><td colspan="6" class="empty-row">暂无涨跌幅达到 1.5% 的记录，或日线尚未更新。</td></tr>
          </tbody>
        </table>
      </div>
      <p class="source-note">按现有覆盖池筛选，最多 20 条。<router-link to="/trend">查看股票 Trend ↗</router-link></p>
    </section>

    <section id="leaders">
      <div class="section-head"><h2>商品趋势榜</h2><span>主力合约日线 · 记录日 {{ payload.commodity_trend_date || '—' }}</span></div>
      <div class="filter-row">
        <button v-for="d in (['3d', '7d', '30d'] as const)" :key="d" :aria-pressed="commodityWindow === d" @click="commodityWindow = d">{{ { '3d': '3天', '7d': '7天', '30d': '30天' }[d] }}</button>
      </div>
      <div class="table-scroll" tabindex="0" role="region" aria-label="商品趋势榜">
        <table>
          <thead><tr><th>商品</th><th>板块</th><th>主力合约</th><th>最新日线价</th><th>周期涨跌</th><th>日期</th></tr></thead>
          <tbody>
            <tr v-for="r in commodityTrendRows" :key="r.symbol">
              <td><strong>{{ r.name }}</strong></td><td>{{ r.category }}</td><td>{{ r.symbol }}</td><td>{{ number(r.price, 3) }}</td>
              <td :class="direction(r.change_pct)">{{ signed(r.change_pct, '%') }}</td><td>{{ r.date }}</td>
            </tr>
            <tr v-if="!commodityTrendRows.length"><td colspan="6" class="empty-row">本周期缺少可用日线或暂无上涨品种。</td></tr>
          </tbody>
        </table>
      </div>
      <p class="source-note">仅列出涨幅为正的前 20 个主力合约，按自然日比较归档收盘价。换月可能造成价格跳变，涨幅不能等同于实际持仓收益。</p>
    </section>
  </div>
</template>

<style scoped>
.macro-page { color: var(--text); }
.heading, .refresh, .section-head, .card-top, .card-foot, .context-line, .filter-row, .jump {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
.heading h1 { font-size: 24px; letter-spacing: -.4px; font-weight: 670; }
.refresh, .section-head span, .source-note, .context-line, .mini-history, .metric-card p {
  font-size: 12px;
  color: var(--text-secondary);
}
.refresh button, select, .filter-row button {
  background: white;
  border: 1px solid var(--border);
  color: var(--text);
  border-radius: var(--radius);
  cursor: pointer;
  padding: 7px 12px;
  font: inherit;
  font-size: 13px;
}
.refresh button:disabled { opacity: .5; cursor: wait; }
.refresh button:not(:disabled):hover, .filter-row button:hover { border-color: var(--accent); }
.jump {
  background: var(--bg);
  overflow-x: auto;
  justify-content: flex-start;
  gap: clamp(15px, 2vw, 32px);
  margin: 8px 0 18px;
  border-bottom: 1px solid var(--border);
  position: sticky;
  top: 0;
  z-index: 5;
  scrollbar-width: thin;
}
.jump a { font-size: 13px; color: var(--text-secondary); padding: 11px 0; white-space: nowrap; }
.jump .short { display: none; }
.jump a:hover, .jump a[aria-current] { color: var(--accent); }
.jump a[aria-current] { box-shadow: inset 0 -2px var(--accent); font-weight: 600; }
section { scroll-margin-top: 56px; min-width: 0; }
#pulse :deep(.quant) { margin: 0; border-color: var(--border); border-radius: 10px; }
#pulse :deep(.q-head h3) { margin: 0; font-size: 18px; }
#pulse :deep(.eyebrow) { display: none; }
#pulse :deep(.briefs) { background: var(--bg-hover); margin: 16px 0 12px; }
#pulse :deep(.market-header), #pulse :deep(.market-row small), #pulse :deep(.briefs small), #pulse :deep(.status-line) { color: var(--text-secondary); }
.section-head { margin: 32px 0 12px; flex-wrap: wrap; }
.section-head h2 { font-size: 18px; font-weight: 640; }
.movers-head span { display: block; margin-top: 4px; }
.card-grid {
  background: var(--border);
  border-radius: 10px;
  border: 1px solid var(--border);
  overflow: hidden;
  display: flex;
  flex-wrap: wrap;
  gap: 1px;
}
.metric-card, .empty-card {
  flex: 1 1 0;
  display: flex;
  flex-direction: column;
  gap: 9px;
  padding: 15px;
  color: var(--text);
  background: white;
  min-width: 0;
  overflow-wrap: anywhere;
}
.empty-card { padding: 24px; text-align: center; color: var(--text-secondary); }
a.metric-card:hover { background: #f6f9f6; }
a.metric-card:focus-visible { outline-offset: -3px; }
.card-top, .card-foot { gap: 5px; font-size: 12px; color: var(--text-secondary); flex-wrap: wrap; }
.card-top span:first-child { font-weight: 550; font-size: 13px; color: var(--text); }
.card-top span + span { font-size: 11px; }
.card-foot { margin-top: auto; }
.metric-card strong { font-size: clamp(19px, 1.5vw, 24px); letter-spacing: -.45px; font-weight: 610; }
.metric-card em { font-size: 12px; font-style: normal; font-weight: 400; color: var(--text-secondary); }
.context-line { flex-wrap: wrap; margin-top: 12px; gap: 6px 14px; justify-content: flex-start; }
.context-line b { color: var(--text); }
.context-line a { margin-left: auto; }
.source-note { margin: 10px 0; line-height: 1.7; }
.source-note summary { cursor: pointer; width: fit-content; }
.source-note p { max-width: 90ch; margin: 5px 0; }
.filter-row { flex-wrap: wrap; gap: 6px; justify-content: flex-start; margin-bottom: 12px; }
.filter-row button[aria-pressed=true] { background: var(--accent); border-color: var(--accent); color: white; }
.filter-row select { margin-left: auto; }
.table-scroll { overflow: auto; max-height: min(68vh, 680px); border: 1px solid var(--border); border-radius: 9px; background: white; }
table { border-collapse: separate; border-spacing: 0; width: 100%; font-size: 13px; white-space: nowrap; text-align: right; }
th, td { padding: 10px 12px; }
th { color: var(--text-secondary); background: #f2f5f1; font-weight: 540; position: sticky; top: 0; z-index: 2; }
td { border-top: 1px solid #ebefeb; background: white; }
tr:hover td { background: var(--bg-hover); }
th:first-child, td:first-child { position: sticky; left: 0; text-align: left; }
th:first-child { z-index: 3; }
td:first-child { z-index: 1; }
th:nth-child(2), td:nth-child(2) { text-align: left; }
td strong { font-weight: 560; }
td.sorted { background: #f7faf7; font-weight: 550; }
.sort { color: inherit; font: inherit; }
th[aria-sort=ascending], th[aria-sort=descending] { color: var(--accent); background: #e6efe7; }
.lagged { color: var(--text-secondary); }
.lagged small, .delayed { color: #925a15; }
.up { color: var(--green); }
.down { color: var(--red); }
td.empty-row { position: static; text-align: center; padding: 32px; color: var(--text-secondary); white-space: normal; }
.error { margin: 12px 0; padding: 10px 14px; background: #fbf2e1; color: #874c17; border-radius: 7px; font-size: 13px; }
@media (min-width: 1100px) {
  #pulse :deep(.market-row), #pulse :deep(.market-header) { grid-template-columns: 1.45fr .65fr 1.1fr 1.5fr 1.4fr 1fr; }
  #pulse :deep(.market-row) { padding-block: 10px; }
  #pulse :deep(.identity) { grid-template-columns: auto 1fr; gap: 3px 8px; align-items: baseline; }
  #pulse :deep(.identity > span) { text-align: right; }
}
@media (max-width: 1200px) {
  .metric-card { flex-basis: 32%; }
  #activity .metric-card { flex-basis: 49%; }
}
@media (max-width: 700px) {
  .heading h1 { font-size: 21px; }
  .refresh span { display: none; }
  .jump { gap: 18px; }
  .section-head { margin-top: 24px; gap: 4px 12px; }
  .section-head h2 { font-size: 17px; }
  .metric-card { flex-basis: 49%; padding: 11px; gap: 6px; }
  .metric-card strong { font-size: 18px; }
  .card-top, .card-foot, .mini-history { font-size: 11px; gap: 3px; }
  .card-top span:first-child { width: 100%; }
  .context-line { align-items: flex-start; flex-direction: column; }
  .context-line a { margin-left: 0; }
  .filter-row button, .filter-row select { font-size: 12px; padding: 7px 9px; }
  th:first-child, td:first-child { max-width: 130px; white-space: normal; }
  th, td { padding-inline: 10px; }
}
@media (max-width: 500px) {
  .jump { gap: 4px; justify-content: space-between; }
  .jump a { min-width: 36px; text-align: center; }
  .jump a span:first-child { display: none; }
  .jump .short { display: inline; }
}
</style>
