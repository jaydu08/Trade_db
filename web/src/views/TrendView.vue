<script setup lang="ts">
import { ref, watch, computed, onMounted, onUnmounted } from 'vue'
import { ElMessage, ElDrawer, ElPagination, ElTable, ElTableColumn, ElTooltip, ElLoadingDirective as vLoading } from 'element-plus'
import api from '../api'
import HeatmapView from './HeatmapView.vue'

interface CapitalSignalItem {
  label: string
  value: string
  direction?: string
  score?: number
  tooltip?: string
  asof?: string
}

interface CapitalSignalCoverage {
  status?: string
  text?: string
  reason?: string
  item_count?: number
  latest_asof?: string
}

interface StockNarrative {
  market: string
  symbol: string
  name: string
  available: boolean
  industry?: string
  industry_source?: string
  main_business?: string
  company_profile?: string
  products?: string
  growth_clue?: string
  profile_updated?: string
  profile_stale?: boolean
  profile_source?: string
  business_source?: string
  sec_business?: string
  sec_filing_date?: string
  sec_filing_url?: string
  sec_form?: string
  market_focus?: string
  website?: string
  profile_quality?: string
}

interface StockEvidenceEvent {
  title: string
  date: string
  source: string
  url: string
  kind: string
  priority: number
}

interface StockEvidence {
  market: string
  symbol: string
  events: StockEvidenceEvent[]
  status: string
  note?: string
}

interface TrendItem {
  rank: number
  symbol: string
  name: string
  market: string
  price: number
  period_change: number
  return_20d: number
  return_60d: number
  amount: number
  turnover_rate: number
  score: number
  catalyst_tags: string
  days_on_list: number
  market_cap: number
  inst_factor: number
  inst_label: string
  inst_change_pp: number
  inst_delta_abs: number
  inst_delta_pct: number
  inst_start_value: number
  inst_end_value: number
  inst_start_date: string
  inst_end_date: string
  inst_metric_unit: string
  inst_date: string
  inst_text: string
  inst_source: string
  inst_direction: string
  capital_signal_items: CapitalSignalItem[]
  capital_signal_score: number
  capital_signal_coverage: CapitalSignalCoverage
  signal_strength: number
  price_date: string
  strength?: number
  liquidity?: number
  excess?: number
  dd?: number
  flags: string[]
  spark: number[]
  sector?: string
  sector_detail?: string
  peer_count?: number
  sector_excess_pp?: number
  inst_used?: boolean
  above_days?: number
}

type TrendMode = 'hot' | 'daily' | 'slow'
interface TrendCacheEntry {
  asof?: string
  pending?: boolean
  valid?: number
  base?: string
  eligible?: number
  sectorLeaders?: Array<{name:string; up:number; count:number; median_pct:number}>
  sectorCoverage?: number
  sectorScored?: number
  steadyCount?: number
  swingCount?: number
  evaluation?: Array<{ horizon:number; complete:number; incomplete:number; late:number; mean_return_pct:{steady:number; reference:number} }>
  swing?: TrendItem[]
  items: TrendItem[]
  ts: number
}

const markets = ['CN', 'HK', 'US']
const labels: Record<string,string> = {CN:'A 股',HK:'港股',US:'美股'}
const pulse = ref<Record<string,any>>({})
const swing = ref(false)
const live = ref(false)
const compactScreen = window.matchMedia('(max-width: 620px)')
const compact = ref(compactScreen.matches)
function syncScreen() { compact.value = compactScreen.matches }
onMounted(() => compactScreen.addEventListener('change', syncScreen))
onUnmounted(() => compactScreen.removeEventListener('change', syncScreen))
const failure = ref('')
async function loadPulse(){
  try {
    const res=await api.get('/trend/pulse')
    pulse.value=Object.fromEntries(res.data.markets.map((m:any)=>[m.market,m]))
  } catch { pulse.value={} }
}
onMounted(loadPulse)
function pathFor(values:number[]){
  if (values.length < 2) return ''
  const lo=Math.min(...values), range=Math.max(...values)-lo||1
  return values.map((v,i)=>(i?'L':'M')+(i*84/(values.length-1)).toFixed(1)+' '+(26-23*(v-lo)/range).toFixed(1)).join(' ')
}
function signed(n:number){
  return Number.isFinite(n) ? (n>0?'+':'')+n.toFixed(2)+'%' : '—'
}
const daysOptions = [1, 3, 7, 14, 30, 60, 90, 180]
const activeMode = ref<TrendMode>('hot')
const activeMarket = ref('CN')
const activeDays = ref(1)
const loading = ref(false)
const loadingKey = ref('')
const refreshingKey = ref('')
const trendCache = ref<Record<string, TrendCacheEntry>>({})
const CACHE_TTL_MS = 5 * 60 * 1000
const narrativeVisible = ref(false)
const narrativeLoading = ref(false)
const narrativeError = ref('')
type NarrativeTarget = Pick<TrendItem, 'symbol' | 'name' | 'market' | 'catalyst_tags'>
const narrativeRow = ref<NarrativeTarget | null>(null)
const narrative = ref<StockNarrative | null>(null)
const narrativeCache = new Map<string, StockNarrative>()
const evidenceCache = new Map<string, StockEvidence>()
const evidence = ref<StockEvidence | null>(null)
const evidenceLoading = ref(false)
let narrativeRequestId = 0

async function loadEvidence(row: NarrativeTarget, key: string, requestId: number) {
  const cached = evidenceCache.get(key)
  evidence.value = cached || null
  evidenceLoading.value = !cached
  if (cached) return
  try {
    const res = await api.get('/trend/narrative/evidence', {
      params: { market: row.market, symbol: row.symbol }, timeout: 25000,
    })
    const result = res.data as StockEvidence
    evidenceCache.set(key, result)
    if (requestId === narrativeRequestId) evidence.value = result
  } catch {
    if (requestId === narrativeRequestId) evidence.value = {
      market: row.market, symbol: row.symbol, events: [], status: 'unavailable',
    }
  } finally {
    if (requestId === narrativeRequestId) evidenceLoading.value = false
  }
}

async function openNarrative(row: NarrativeTarget) {
  narrativeRow.value = row
  narrativeVisible.value = true
  narrativeError.value = ''
  const key = `${row.market}:${row.symbol}`
  const requestId = ++narrativeRequestId
  void loadEvidence(row, key, requestId)
  const cached = narrativeCache.get(key)
  narrative.value = cached || null
  if (cached) {
    narrativeLoading.value = false
    return
  }
  narrativeLoading.value = true
  try {
    const res = await api.get('/trend/narrative', {
      params: { market: row.market, symbol: row.symbol }, timeout: 45000,
    })
    const detail = res.data as StockNarrative
    narrativeCache.set(key, detail)
    if (requestId === narrativeRequestId) narrative.value = detail
  } catch (e: any) {
    if (requestId === narrativeRequestId) {
      narrativeError.value = e?.response?.data?.detail || '公司资料暂时无法读取'
    }
  } finally {
    if (requestId === narrativeRequestId) narrativeLoading.value = false
  }
}

const pageSize = ref(20)
const currentPage = ref(1)
const sortProp = ref<string>('')
const sortOrder = ref<'ascending' | 'descending' | ''>('')

function makeCacheKey(
  mode: TrendMode = activeMode.value,
  market: string = activeMarket.value,
  days: number = activeDays.value,
): string {
  return mode === 'hot' ? `${mode}:${market}:${days}:${live.value}` : `${mode}:${market}`
}

function resetTableState() {
  currentPage.value = 1
  sortProp.value = ''
  sortOrder.value = ''
}

function wait(ms: number) {
  return new Promise((resolve) => window.setTimeout(resolve, ms))
}

function normalizeTrendItems(mkt: string, items: any[], mode: TrendMode): TrendItem[] {
  return (items || []).map((item: any, idx: number) => ({
    rank: idx + 1,
    symbol: item.symbol || '',
    name: item.name || '',
    market: mkt,
    price: item.price ?? 0,
    period_change: mode === 'slow' ? (item.return_60d ?? item.return_pct ?? 0) : (item.return_pct ?? 0),
    return_20d: item.return_20d ?? 0,
    return_60d: item.return_60d ?? item.return_pct ?? 0,
    amount: item.amount ?? 0,
    turnover_rate: item.turnover_rate ?? 0,
    score: item.trend_score ?? 0,
    catalyst_tags: item.catalyst_tags || '',
    days_on_list: item.days_on_list ?? 0,
    market_cap: item.market_cap ?? 0,
    inst_factor: item.inst_factor ?? 0,
    inst_label: item.inst_label || '',
    inst_change_pp: item.inst_change_pp ?? 0,
    inst_delta_abs: item.inst_delta_abs ?? item.inst_change_pp ?? 0,
    inst_delta_pct: item.inst_delta_pct ?? 0,
    inst_start_value: item.inst_start_value ?? 0,
    inst_end_value: item.inst_end_value ?? 0,
    inst_start_date: item.inst_start_date || '',
    inst_end_date: item.inst_end_date || item.inst_date || '',
    inst_metric_unit: item.inst_metric_unit || 'percentage_point',
    inst_date: item.inst_date || '',
    inst_text: item.inst_text || '',
    inst_source: item.inst_source || '',
    inst_direction: item.inst_direction || '',
    capital_signal_items: Array.isArray(item.capital_signal_items) ? item.capital_signal_items : [],
    capital_signal_score: item.capital_signal_score ?? 0,
    capital_signal_coverage: item.capital_signal_coverage || {},
    signal_strength: item.signal_strength ?? 0,
    strength: item.market_percentile, liquidity: item.liquidity_percentile, excess: item.excess_pp,
    dd: item.drawdown, flags: item.flags || [], spark: item.spark || [], sector: item.sector,
    inst_used: item.inst_used, above_days: item.above_days,
    peer_count: item.peer_count, sector_excess_pp: item.sector_excess_pp,
    sector_detail: [item.sector_source,item.sector_asof,item.peer_count>=5 ? '同行样本 '+item.peer_count+' 只' : ''].filter(Boolean).join(' · '),
    price_date: item.price_date || '',
  }))
}

async function fetchTrend(force = false) {
  failure.value = ''
  if(force) loadPulse()
  const mode = activeMode.value
  const market = activeMarket.value
  const days = activeDays.value
  if (mode === 'hot' && days === 1) return
  const key = makeCacheKey(mode, market, days)
  const cached = trendCache.value[key]
  const isFresh = cached && (Date.now() - cached.ts < CACHE_TTL_MS)

  if (!force && isFresh) {
    if (loadingKey.value !== key) loading.value = false
    return
  }

  const hasCachedRows = Boolean(cached?.items?.length)
  if (hasCachedRows) {
    refreshingKey.value = key
    if (loadingKey.value !== key) loading.value = false
  } else {
    loadingKey.value = key
    loading.value = true
  }
  try {
    let endpoint = live.value ? '/trend' : '/trend/close'
    const params: Record<string, number | string> = { limit: 100, market, refresh_prices: 1, force_refresh: force ? 1 : 0 }
    if (mode === 'hot') {
      params.days = days
    } else if (mode === 'daily') {
      endpoint = '/trend/daily'
    } else if (mode === 'slow') {
      endpoint = '/trend/slow'
    }

    const maxAttempts = mode === 'daily' || mode === 'slow' ? 2 : 1
    const requestTimeout = mode === 'slow' ? 90000 : mode === 'daily' ? 60000 : 30000
    let res: any = null
    let lastError: any = null
    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      try {
        res = await api.get(endpoint, { params, timeout: requestTimeout })
        break
      } catch (err: any) {
        lastError = err
        if (attempt < maxAttempts) await wait(800)
      }
    }
    if (!res) throw lastError

    const raw = res.data.markets || {}
    const sourceItems = Array.isArray(raw[market]) ? raw[market] : []
    const nextItems = normalizeTrendItems(market, sourceItems, mode)
    trendCache.value = { ...trendCache.value, [key]: { items: nextItems, ts: Date.now(),
      asof: res.data.meta?.[market]?.session_date, pending: res.data.meta?.[market]?.pending,
      valid: res.data.meta?.[market]?.counts?.ranking_pool ?? res.data.meta?.[market]?.counts?.valid, base: res.data.meta?.[market]?.baseline_date,
      eligible: res.data.meta?.[market]?.counts?.eligible,
      sectorCoverage: res.data.meta?.[market]?.sector_coverage ?? res.data.meta?.[market]?.counts?.sector_coverage,
      sectorLeaders: res.data.meta?.[market]?.sector_leaders,
      sectorScored: res.data.meta?.[market]?.counts?.sector_scored,
      steadyCount: res.data.meta?.[market]?.counts?.steady,
      swingCount: res.data.meta?.[market]?.counts?.swing,
      evaluation: res.data.meta?.[market]?.evaluation,
      swing: normalizeTrendItems(market,res.data.swing?.[market]||[],mode) } }
  } catch (e: any) {
    if(key === makeCacheKey()) failure.value=hasCachedRows?'刷新失败，保留上次结果':'行情暂不可用，请重试'
    if (!hasCachedRows || force) {
      ElMessage.error(e?.response?.data?.detail || '加载趋势数据失败')
    } else {
      console.warn('Trend background refresh failed:', e)
    }
  } finally {
    if (loadingKey.value === key) {
      loading.value = false
      loadingKey.value = ''
    }
    if (refreshingKey.value === key) {
      refreshingKey.value = ''
    }
  }
}

const currentCache = computed<TrendCacheEntry | undefined>(() => trendCache.value[makeCacheKey()])
const currentItems = computed<TrendItem[]>(() => (activeMode.value==='slow' && swing.value ? currentCache.value?.swing : currentCache.value?.items) || [])
watch(swing,resetTableState)
const isRefreshingCurrent = computed(() => refreshingKey.value === makeCacheKey())
const currentCacheAgeText = computed(() => {
  const ts = currentCache.value?.ts || 0
  if (!ts) return ''
  const ageMs = Date.now() - ts
  if (ageMs < 60_000) return '刚刚更新'
  const mins = Math.max(1, Math.round(ageMs / 60_000))
  if (mins < 60) return `${mins}分钟前更新`
  const hours = Math.round(mins / 60)
  return `${hours}小时前更新`
})

const sortedItems = computed<TrendItem[]>(() => {
  const list = [...currentItems.value]
  if (!sortProp.value || !sortOrder.value) return list

  const factor = sortOrder.value === 'ascending' ? 1 : -1
  const prop = sortProp.value as keyof TrendItem
  list.sort((a, b) => {
    const va = Number((a as any)[prop] ?? 0)
    const vb = Number((b as any)[prop] ?? 0)
    if (va === vb) return 0
    return va > vb ? factor : -factor
  })
  return list
})

const totalItems = computed(() => sortedItems.value.length)

const pagedItems = computed<TrendItem[]>(() => {
  const start = (currentPage.value - 1) * pageSize.value
  const end = start + pageSize.value
  return sortedItems.value.slice(start, end)
})

// A single click can change both mode and period. Fetch once per settled query.
watch([activeMarket, activeMode, activeDays, live], () => {
  swing.value=false
  resetTableState()
  fetchTrend()
})

watch(pageSize, () => {
  currentPage.value = 1
})

function pctClass(v: number) {
  return v > 0 ? 'pct-up' : v < 0 ? 'pct-down' : ''
}

function scoreStars(score: number): number {
  if (score >= 50) return 5
  if (score >= 30) return 4
  if (score >= 15) return 3
  if (score >= 5) return 2
  if (score > 0) return 1
  return 0
}

function formatCap(v: number, market: string): string {
  if (!v) return '-'
  if (market === 'US') {
    if (v >= 10000) return (v / 10000).toFixed(2) + '万亿美元'
    if (v >= 1000) return v.toFixed(0) + '亿美元'
    if (v >= 100) return v.toFixed(1) + '亿美元'
    return v.toFixed(2) + '亿美元'
  }
  if (v >= 10000) return (v / 10000).toFixed(2) + '万亿'
  if (v >= 1000) return v.toFixed(0) + '亿'
  if (v >= 100) return v.toFixed(1) + '亿'
  return v.toFixed(2) + '亿'
}


function formatAmount(v: number, market: string): string {
  if (!v) return '-'
  const unit = market === 'US' ? '美元' : market === 'HK' ? '港币' : '元'
  if (v >= 1_0000_0000) return (v / 1_0000_0000).toFixed(1) + '亿' + unit
  if (v >= 1_0000_0000 / 10) return (v / 1_0000_0000).toFixed(2) + '亿' + unit
  if (v >= 1_0000) return (v / 1_0000).toFixed(0) + '万' + unit
  return v.toFixed(0) + unit
}


function formatTurnover(v: number): string {
  if (!v) return '-'
  return `${Number(v).toFixed(2)}%`
}

function changeLabel(): string {
  if (activeMode.value === 'daily') return '当日涨幅'
  if (activeMode.value === 'slow') return '60日涨幅'
  return activeDays.value + '日涨幅'
}

function metaPrefix(): string {
  if (activeMode.value === 'daily') return '当日强势候选'
  if (activeMode.value === 'slow') return '慢趋势候选'
  return '共'
}

function formatDate(v: string): string {
  if (!v) return '-'
  return String(v).slice(0, 10)
}

function chipItems(row: TrendItem): CapitalSignalItem[] {
  const items = Array.isArray(row.capital_signal_items) ? row.capital_signal_items : []
  if (items.length) return items
  if (row.inst_text) {
    const label = row.inst_label || (row.market === "US" ? "内部人" : row.market === "HK" ? "南向" : "北向")
    const delta = Number(row.inst_delta_abs || row.inst_change_pp || 0)
    const value = Math.abs(delta) >= 0.005 ? formatSigned(delta, row.inst_metric_unit === "percent" ? 3 : 2) + "%" : "持平"
    return [{ label, value, direction: row.inst_direction, tooltip: row.inst_text }]
  }
  return []
}

function visibleChipItems(row: TrendItem): CapitalSignalItem[] {
  return chipItems(row).slice(0, 2)
}

function hiddenChipCount(row: TrendItem): number {
  return Math.max(0, chipItems(row).length - visibleChipItems(row).length)
}

function coverageClass(row: TrendItem): string {
  const status = String(row.capital_signal_coverage?.status || '')
  if (status === 'complete') return 'coverage-complete'
  if (status === 'partial') return 'coverage-partial'
  if (status === 'missing') return 'coverage-missing'
  return 'coverage-unknown'
}

function coverageText(row: TrendItem): string {
  return row.capital_signal_coverage?.text || (chipItems(row).length ? '部分' : '缺失')
}

function coverageTooltip(row: TrendItem): string {
  const reason = row.capital_signal_coverage?.reason || ''
  const latest = row.capital_signal_coverage?.latest_asof || ''
  const chip = chipTooltip(row)
  return [chip, reason, latest ? `最新披露: ${latest}` : ''].filter(Boolean).join(' / ')
}

function formatSigned(v: number, digits = 2): string {
  const n = Number(v || 0)
  return `${n > 0 ? "+" : ""}${n.toFixed(digits)}`
}

function chipClass(item: CapitalSignalItem): string {
  const dir = String(item.direction || "")
  const score = Number(item.score || 0)
  if (dir.includes("增") || dir.includes("流入") || dir.includes("集中") || score > 0) return "chip-up"
  if (dir.includes("减") || dir.includes("流出") || dir.includes("分散") || score < 0) return "chip-down"
  return "chip-flat"
}

function chipTooltip(row: TrendItem): string {
  const parts = chipItems(row)
    .map((item) => item.tooltip || `${item.label}${item.value}${item.asof ? ` (${item.asof})` : ""}`)
    .filter(Boolean)
  if (!parts.length && row.inst_text) parts.push(row.inst_text)
  return parts.join(" / ")
}

function handleSortChange(payload: any) {
  const prop = payload?.prop
  const order = payload?.order
  sortProp.value = (prop as string) || ''
  sortOrder.value = (order as any) || ''
  currentPage.value = 1
}

</script>

<template>
  <div class="trend-view">
    <div class="heading"><h1>股票趋势</h1><span>慢趋势样本 · 最近收盘表现</span></div>
    <section class="pulse" aria-label="选择市场">
      <button v-for="m in markets" :key="m" :aria-pressed="m===activeMarket"
              :class="{chosen:m===activeMarket}" @click="activeMarket=m">
        <span class="venue"><b>{{ labels[m] }}</b><small>{{ pulse[m]?.session_date || '—' }}</small></span>
        <template v-if="pulse[m]?.count">
          <span class="summary"><strong :class="pctClass(pulse[m].median)">{{ signed(pulse[m].median) }}</strong><small>涨幅中位数</small>
            <span class="breadth">{{ pulse[m].up }} 涨　{{ pulse[m].down }} 跌</span>
          </span>
          <span class="track"><i :style="{width:pulse[m].above_ma20_pct+'%'}"></i></span>
          <small class="foot">站上 20 日线 {{ pulse[m].above_ma20_pct }}% <span>{{ pulse[m].count }} 只</span></small>
        </template>
        <small v-else>样本待更新</small>
      </button>
    </section>
    <div class="toolbar">
      <div class="mode-group">
        <button class="mode-btn" :class="{ active: activeMode === 'hot' && activeDays===1 }" @click="activeDays=1;activeMode='hot'">当日精选</button>
        <button class="mode-btn" :class="{ active: activeMode === 'hot' && activeDays!==1 }" @click="activeDays=activeDays===1?7:activeDays;activeMode='hot'">热门趋势</button>
        <button class="mode-btn" :class="{ active: activeMode === 'slow' }" @click="activeMode='slow'">慢趋势</button>
      </div>
      <template v-if="activeMode==='hot' && activeDays!==1">
        <div class="days-group">
          <button v-for="d in daysOptions.slice(1)" :key="d" class="days-btn" :class="{active: activeDays===d}" @click="activeDays=d">{{ d }}天</button>
        </div>
        <button class="switch" @click="live=!live">{{ live ? '盘中参考 · 切回收盘' : '收盘榜 · 查看盘中' }}</button>
      </template>
      <div v-if="activeMode==='slow'" class="days-group">
        <button class="days-btn" :class="{active: !swing}" @click="swing=false">稳步上行 {{ currentCache?.steadyCount ?? '—' }}</button>
        <button class="days-btn" :class="{active: swing}" @click="swing=true">高波动 {{ currentCache?.swingCount ?? '—' }}</button>
      </div>
      <button v-if="!(activeMode === 'hot' && activeDays === 1)" class="refresh-btn" :disabled="isRefreshingCurrent" @click="fetchTrend(true)">
        {{ isRefreshingCurrent ? '更新中' : '刷新' }}
      </button>
    </div>
    <HeatmapView v-if="activeMode === 'hot' && activeDays === 1" :initial-market="activeMarket" @select-stock="openNarrative" />
    <template v-else>
    <div class="scope">
      <b>{{ labels[activeMarket] }} · {{ activeMode==='slow' ? (swing ? '高波动' : '稳步上行') : live ? '盘中参考' : '收盘榜' }}</b>
      <span v-if="currentCache?.asof">{{ currentCache.base ? currentCache.base+' → ' : '' }}{{ currentCache.asof }}</span>
      <span v-if="currentCache?.valid">有效 {{ currentCache.valid }} 只 · {{ activeMode==='slow' ? '两组合计达标' : '上涨' }} {{ currentCache.eligible }} 只 · 展示 {{ totalItems }} 只</span>
      <span v-if="failure">{{ failure }}</span>
      <span v-else-if="currentCache?.pending">同一窗口的行情不足，暂停排名</span>
      <span v-else-if="!currentCache?.asof">{{ currentCacheAgeText }}</span>
    </div>
    <div v-if="currentCache?.sectorLeaders?.length" class="sector-line">
      <b>行业同涨</b>
      <span v-for="g in currentCache.sectorLeaders" :key="g.name">{{ g.name }}　<strong class="pct-up">{{ signed(g.median_pct) }}</strong>　{{g.up}} / {{g.count}} 涨</span>
    </div>
    <details class="slow-help" v-if="activeMode==='hot'">
      <summary>{{ live ? '盘中数据如何解读？' : '涨幅、强度与排序口径' }}</summary>
      <p v-if="live">原实时算法，更新价格可能来自不同盘口时刻，使用原趋势分，不能和收盘榜直接比较。</p>
      <p v-else>按自然日回溯，休市取前一个交易日。仅展示起止日齐全且上涨的标的，强度按同窗口全部有效样本计算。价格强度占 75%，末日成交额分位占 15%，近期进入趋势池的天数占 10%。成交额缺失则其余权重归一。价格未统一复权，留意分红和拆股。仅覆盖归档样本，长周期可含通过收盘校验的 Yahoo 日线，180 日覆盖较窄。</p>
      <p v-if="!live && currentCache?.valid">行业标签覆盖 {{ currentCache.sectorCoverage ?? 0 }} / {{ currentCache.valid }} 只。同行至少 5 只，超过一半上涨且收益中位数高于零和同池中位数，按中位数取前 3 组。A 股取本地行业，港美股按 iShares 公开分类。行业同涨仅描述样本，不参与热门榜打分。</p>
    </details>
    <details v-if="activeMode === 'slow'" class="slow-help">
      <summary>如何入选？机构持仓仅在有可核验数据时计分</summary>
      <p>近 40 个交易日最大回撤达到 25%，或近 20 日对数收益均方根达到 4% 且处于同池最高一成，或有至少 3 天涨幅达到 8%，单列高波动。每组最多 10 只，组内按原评分排序。分类用于观察风险，未验证更高收益。</p>
      <p>市值从高到低分四档，{{ activeMarket === 'US' ? '2000 / 500 / 100 / 30 亿美元' : '3000 / 800 / 200 / 100 亿' + (activeMarket === 'HK' ? '港元' : '元') }}。20 / 60 自然日涨幅分别至少为 4% / 10%、7% / 15%、10% / 20%、12% / 25%。按不复权收盘价计算，基准日休市则取此前交易日。</p>
      <p>同池强度至少 P60，流动性至少 P20。P90 表示超过约 90% 的同市场候选。流动性以近 20 个交易日收盘价乘成交股数的中位数估算。收盘价不低于 20 日线，20 日线高于 60 日线至少 1%，距 60 日高点回撤不超过 15%。</p>
      <p>相对强度 30%、持续性 25%、流动性 20%、回撤与波动 15%、机构持仓变化 10%。同行至少 5 只才加入行业比较。持仓数据不足时按其余四项归一，入榜不代表机构正在买入。</p>
      <p v-if="currentCache?.valid">行业覆盖 {{currentCache.sectorCoverage}} / {{currentCache.valid}} 只，达标标的中 {{currentCache.sectorScored}} 只计入行业相对强度。A 股按本地行业，港美股用 iShares 持仓的行业字段，不采用基金权重。</p>
      <template v-if="currentCache?.evaluation?.length">
        <b>上线后对照</b>
        <p>以信号后下一交易日收盘为起点，比较稳步组和原评分榜各前 10 只的等权涨跌。观察期可能重叠，未扣交易成本。缺价整期不计。</p>
        <p v-for="stat in currentCache.evaluation" :key="stat.horizon">{{ stat.horizon }} 个交易日 ·
          <template v-if="stat.complete">{{ stat.complete }} 期 · 稳步组 {{ signed(stat.mean_return_pct.steady) }} · 原榜 {{ signed(stat.mean_return_pct.reference) }}</template>
          <template v-else>尚无完整样本</template>
          <span v-if="stat.incomplete || stat.late"> · 缺数或迟到 {{ stat.incomplete + stat.late }} 期</span>
        </p>
      </template>
    </details>
    <el-table :key="makeCacheKey()+String(swing)" :empty-text="failure || (currentCache?.pending || !currentCache ? '同窗口数据不足，暂不排名' : '本期没有符合条件的标的')" :data="pagedItems" v-loading="loading" size="small" @sort-change="handleSortChange">
      <el-table-column v-if="!compact" prop="rank" label="#" width="40" />
      <el-table-column label="标的 / 公司资料" :min-width="compact ? 128 : 152">
        <template #default="{ row }">
          <button class="ticker" :title="row.sector_detail" @click="openNarrative(row)"><b>{{ row.name || row.symbol }} ↗</b><small>{{ row.symbol }} {{ row.sector }}</small></button>
        </template>
      </el-table-column>
      <el-table-column :label="activeMode==='hot' && live ? '现价':'收盘价'" width="84" align="right">
        <template #default="{ row }">{{ row.price ? row.price.toFixed(2) : '—' }}</template>
      </el-table-column>
      <el-table-column prop="period_change" :label="changeLabel()" :width="activeDays === 180 ? 110 : 96" sortable="custom">
        <template #default="{ row }">
          <span :class="pctClass(row.period_change)">
            {{ row.period_change > 0 ? '+' : '' }}{{ row.period_change.toFixed(1) }}%
          </span>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode === 'slow'" prop="return_20d" label="20日涨幅" width="96" sortable="custom">
        <template #default="{ row }">
          <span :class="pctClass(row.return_20d)">
            {{ row.return_20d > 0 ? '+' : '' }}{{ row.return_20d.toFixed(1) }}%
          </span>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow'" label="近20日" width="102">
        <template #default="{row}"><svg v-if="row.spark.length>1" viewBox="0 0 84 29" width="84" height="29" role="img" aria-label="近20个交易日收盘走势"><path :d="pathFor(row.spark)" fill="none" stroke="var(--accent)" stroke-width="1.7"/></svg><span v-else>—</span></template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow' || !live" label="同池强度" prop="strength" width="96" sortable="custom">
        <template #default="{row}"><b>{{ row.strength!=null ? 'P'+row.strength.toFixed(0) : '—' }}</b>
          <small class="muted" v-if="row.excess!=null">{{ row.excess>0?'+':'' }}{{row.excess.toFixed(1)}}pp</small>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow'" label="40日回撤" width="103" prop="dd" sortable="custom">
        <template #default="{row}">{{row.dd!=null ? (row.dd*100).toFixed(1)+'%' : '—'}}</template>
      </el-table-column>
      <el-table-column prop="score" label="评分" width="78" sortable="custom">
        <template #default="{row}"><b>{{ row.score.toFixed(1) }}</b></template>
      </el-table-column>
      <el-table-column prop="market_cap" label="市值" width="113" sortable="custom">
        <template #default="{row}">{{ formatCap(row.market_cap, row.market) }}</template>
      </el-table-column>
      <el-table-column prop="amount" label="成交额" width="115" sortable="custom">
        <template #default="{row}">{{formatAmount(row.amount,row.market)}}</template>
      </el-table-column>
      <el-table-column :label="activeMode==='slow'?'趋势特征':'上榜记录与线索'" min-width="172">
        <template #default="{row}">
          <span v-if="activeMode==='slow'"><b class="risk" v-if="row.flags.length">{{ row.flags.join(' · ') }}<br/></b>{{row.above_days}}/20 日位于均线上方 · 流动性 P{{ row.liquidity?.toFixed(0) }}</span>
          <span v-else>{{ row.sector_excess_pp!=null ? '相对同行 '+(row.sector_excess_pp>0?'+':'')+row.sector_excess_pp.toFixed(1)+' 个百分点' : '' }}<br v-if="row.sector_excess_pp!=null && row.catalyst_tags"/>{{ row.catalyst_tags || (row.sector_excess_pp==null ? '—' : '') }}</span>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='hot'" prop="days_on_list" label="入池天数" width="100" sortable="custom"/>
      <el-table-column label="筹码证据" min-width="140" prop="capital_signal_score" sortable="custom">
        <template #default="{row}">
          <el-tooltip v-if="chipItems(row).length" :content="chipItems(row).map(x=>(x.tooltip||x.label)+' '+(x.asof||'')).join(' · ')" placement="top">
            <div class="chip-wrap"><span v-for="item in visibleChipItems(row)" :key="item.label" class="capital-chip" :class="chipClass(item)">{{ item.label }} {{item.value}}</span></div>
          </el-tooltip>
          <small class="muted" v-if="activeMode==='slow'">{{row.inst_used?'持仓已计分':'持仓未计分'}}</small>
          <small v-else-if="!chipItems(row).length" class="muted">暂无核验</small>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='hot' && live" label="价格日期" width="110" prop="price_date"/>
    </el-table>

    <div class="pager-wrap" v-if="totalItems>20">
      <el-pagination
        v-model:current-page="currentPage"
        v-model:page-size="pageSize"
        :page-sizes="[20, 50, 100]"
        layout="total, sizes, prev, pager, next"
        :total="totalItems"
        background
      />
    </div>

    </template>
    <el-drawer v-model="narrativeVisible" :title="`${narrativeRow?.name || narrativeRow?.symbol || '公司'} · 公司脉络`" size="min(520px, 100vw)">
      <div v-loading="narrativeLoading" class="narrative-panel">
        <p class="narrative-note">公司资料与行情榜分开更新；行业可能为规则推断。以下不是投资建议，也不把涨幅当作新闻催化。</p>
        <p v-if="narrativeError" class="narrative-error">{{ narrativeError }}</p>
        <template v-if="narrative && narrative.available">
          <div class="narrative-meta">
            <span>{{ narrative.market }} · {{ narrative.symbol }}</span>
            <span v-if="narrative.profile_updated">资料同步 {{ narrative.profile_updated }}</span>
            <span v-if="narrative.profile_stale" class="narrative-stale">资料超过 180 天</span>
            <span v-if="narrative.profile_quality === 'partial'" class="narrative-stale">资料待补齐</span>
          </div>
          <section class="narrative-section">
            <h3>所属行业</h3>
            <p>{{ narrative.industry || '暂无可核实分类' }}</p>
            <small v-if="narrative.industry_source">{{ narrative.industry_source }}</small>
            <small v-if="narrative.website"><a :href="narrative.website" target="_blank" rel="noopener noreferrer">公司网站 ↗</a>（Finnhub 收录，链接需自行核对）</small>
          </section>
          <section class="narrative-section">
            <h3>主营业务<span v-if="narrative.business_source"> · {{ narrative.business_source }}</span></h3>
            <p>{{ narrative.main_business || narrative.company_profile || '暂无可靠的主营业务描述，不能仅凭行业分类推断。' }}</p>
            <small v-if="narrative.products">产品线：{{ narrative.products }}</small>
          </section>
          <section v-if="narrative.sec_business && narrative.sec_business !== narrative.main_business" class="narrative-section">
            <h3>SEC {{ narrative.sec_form || '年报' }} 业务说明 · 英文原文</h3>
            <p>{{ narrative.sec_business }}</p>
            <small>摘自 {{ narrative.sec_form === '20-F' ? '20-F Item 4.B' : '10-K Item 1' }}；原文不是自动翻译，也不代表最新经营变化。</small>
          </section>
          <p v-if="narrative.sec_filing_url" class="narrative-source">SEC {{ narrative.sec_form }} 申报于 {{ narrative.sec_filing_date || '日期待核' }} · <a :href="narrative.sec_filing_url" target="_blank" rel="noopener noreferrer">核对原始申报 ↗</a></p>
          <section v-if="narrative.main_business && narrative.company_profile" class="narrative-section">
            <h3>公司简介补充</h3>
            <p>{{ narrative.company_profile }}</p>
          </section>
          <section class="narrative-section">
            <h3>资料中的增长方向</h3>
            <p>{{ narrative.growth_clue || '现有公司简介没有明确的扩张或研发方向描述；需以较新财报、公告核验。' }}</p>
            <small>摘自公司资料中的明确表述，不是业绩预测。</small>
          </section>
          <section class="narrative-section">
            <h3>市场在交易什么？</h3>
            <p>{{ evidence?.events?.length ? '以下是近期公司相关公告/新闻线索，尚不能据此确认价格变动原因。' : narrative.market_focus }}</p>
            <p v-if="evidenceLoading" class="evidence-state">近期公告与新闻检索中…</p>
            <template v-else-if="evidence?.events?.length">
              <div class="evidence-list">
                <a v-for="event in evidence.events" :key="event.url" class="evidence-item"
                   :href="event.url" target="_blank" rel="noopener noreferrer">
                  <span class="evidence-date">{{ event.date }} · {{ event.source }} · {{ event.kind }}</span>
                  <span class="evidence-title">{{ event.title }} ↗</span>
                </a>
              </div>
              <small>{{ evidence.note || '仅为近期公司相关线索，不代表价格变动原因。' }}</small>
              <small v-if="narrative.market === 'US'">美股标题保留来源原文；请点击原文核实具体内容。</small>
            </template>
            <p v-else-if="evidence" class="evidence-state">{{ evidence.status === 'unavailable' ? '来源暂时不可用，稍后再试。' : evidence.status === 'routine_only' ? '近期仅检索到例行披露，未见值得单列的事项标题。' : '本次未取得可核实的近期公告或新闻。' }}</p>
            <small v-if="narrativeRow?.catalyst_tags">榜单规则线索（未经新闻核实）：{{ narrativeRow.catalyst_tags }}</small>
          </section>
          <p class="narrative-source">{{ narrative.profile_source || 'Finnhub 公司身份资料' }}<span v-if="narrative.profile_updated"> · {{ narrative.profile_updated }}</span>。同步日期不等于财报发布日期；主营描述仅使用已有公司资料原文。</p>
        </template>
        <p v-else-if="narrative && !narrative.available" class="narrative-empty">该股票暂无本地公司档案；不会按同名公司拼接资料。</p>
      </div>
    </el-drawer>
  </div>
</template>

<style scoped>
.sector-line{display:flex;align-items:baseline;gap:6px 20px;flex-wrap:wrap;font-size:13px;margin:10px 0;color:var(--text-secondary,#55665d)}
.sector-line b{color:var(--text-primary,#21362a)}
.trend-view { max-width: 1440px; }
.market-subnav { display: flex; gap: 8px; margin-bottom: 16px; }
.market-subnav button { border: 1px solid var(--border); background: white; border-radius: 6px; padding: 7px 12px; cursor: pointer; }
.market-subnav button.active { color: white; background: #222b25; }
.toolbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px 18px;
  margin-bottom: 16px;
}
.mode-group, .tab-group, .days-group {
  display: flex;
  gap: 2px;
  background: var(--bg-hover);
  border-radius: var(--radius);
  padding: 2px;
}
.mode-btn, .tab-btn, .days-btn {
  padding: 5px 12px;
  font-size: 13px;
  border-radius: 4px;
  color: var(--text-secondary);
  transition: all 0.15s;
}
.mode-btn.active, .tab-btn.active, .days-btn.active {
  background: white;
  color: var(--text);
  font-weight: 500;
  box-shadow: 0 1px 2px rgba(0,0,0,0.06);
}
.meta-text {
  margin-left: auto;
  font-size: 12px;
  color: var(--text-secondary);
}
.refresh-btn {
  padding: 5px 11px;
  border: 1px solid rgba(15, 23, 42, 0.08);
  border-radius: 999px;
  font-size: 12px;
  font-weight: 600;
  color: var(--text);
  background: white;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  transition: all 0.15s ease;
}
.refresh-btn:hover:not(:disabled) {
  transform: translateY(-1px);
  box-shadow: 0 3px 10px rgba(15, 23, 42, 0.08);
}
.refresh-btn.refreshing,
.refresh-btn:disabled {
  color: var(--text-secondary);
  cursor: default;
  background: var(--bg-hover);
  box-shadow: none;
}
.mode-criteria {
  padding: 4px 10px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 600;
  white-space: nowrap;
}
.slow-help { font-size: 13px; line-height: 1.65; margin: 8px 0; color: var(--text-secondary); }
.slow-help summary { cursor: pointer; }
.slow-criteria {
  color: #8a4b00;
  background: rgba(245, 158, 11, 0.12);
}
.daily-criteria {
  color: #155eef;
  background: rgba(21, 94, 239, 0.09);
}
.catalyst-text {
  font-size: 12px;
  color: var(--text-secondary);
}
.chip-wrap {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
}
.capital-chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  max-width: 104px;
  padding: 2px 6px;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 600;
  line-height: 1.25;
  white-space: nowrap;
}
.chip-label {
  opacity: 0.82;
}
.chip-up {
  color: #b42318;
  background: rgba(180, 35, 24, 0.08);
}
.chip-down {
  color: #027a48;
  background: rgba(2, 122, 72, 0.08);
}
.chip-flat {
  color: var(--text-secondary);
  background: var(--bg-hover);
}
.chip-more {
  display: inline-flex;
  align-items: center;
  padding: 2px 5px;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 600;
  color: var(--text-secondary);
  background: rgba(120, 119, 116, 0.12);
}
.inst-empty {
  font-size: 12px;
  color: var(--text-secondary);
}
.coverage-dot {
  display: inline-flex;
  align-items: center;
  padding: 2px 5px;
  border-radius: 999px;
  font-size: 10px;
  font-weight: 700;
  white-space: nowrap;
}
.coverage-empty {
  display: inline-flex;
  align-items: center;
  padding: 2px 7px;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 700;
}
.coverage-complete {
  color: #155eef;
  background: rgba(21, 94, 239, 0.08);
}
.coverage-partial {
  color: #b54708;
  background: rgba(181, 71, 8, 0.10);
}
.coverage-missing, .coverage-unknown {
  color: var(--text-secondary);
  background: rgba(120, 119, 116, 0.12);
}
.score-wrap {
  display: flex;
  align-items: center;
  gap: 6px;
}
.stars {
  font-size: 13px;
  color: #F2C94C;
  letter-spacing: 0;
}
.score-num {
  font-size: 12px;
  color: var(--text-secondary);
}
.pager-wrap {
  margin-top: 12px;
  display: flex;
  justify-content: flex-end;
}
.profile-link { color: #155eef; font-size: 12px; white-space: nowrap; }
.profile-link:hover { text-decoration: underline; }
.narrative-panel { min-height: 120px; padding: 0 4px 20px; }
.narrative-note, .narrative-source { color: var(--text-secondary); font-size: 12px; line-height: 1.6; }
.narrative-error { color: #b42318; }
.narrative-empty { color: var(--text-secondary); line-height: 1.7; }
.narrative-meta { display: flex; flex-wrap: wrap; gap: 6px 12px; margin: 18px 0; color: var(--text-secondary); font-size: 12px; }
.narrative-stale { color: #b54708; }
.narrative-section { padding: 15px 0; border-top: 1px solid rgba(15, 23, 42, 0.08); }
.narrative-section h3 { margin: 0 0 8px; font-size: 14px; }
.narrative-section p { margin: 0; line-height: 1.75; font-size: 13px; white-space: pre-wrap; }
.narrative-section small { display: block; margin-top: 7px; line-height: 1.6; color: var(--text-secondary); }
.evidence-state { margin-top: 10px !important; color: var(--text-secondary); font-size: 12px !important; }
.evidence-list { display: grid; gap: 7px; margin-top: 12px; }
.evidence-item { display: grid; gap: 3px; padding: 9px 10px; border-radius: 7px; background: var(--bg-hover); text-decoration: none; }
.evidence-item:hover .evidence-title { text-decoration: underline; }
.evidence-date { color: var(--text-secondary); font-size: 11px; }
.evidence-title { color: #155eef; font-size: 12px; line-height: 1.5; }
</style>

<style scoped>
.trend-view{max-width:100%; min-width:0}
.heading,.venue,.summary,.foot,.scope{display:flex;align-items:baseline;gap:10px}
.heading {margin-bottom:16px;flex-wrap:wrap}
.heading h1{font-size:23px;margin:0}
.heading span, .scope, .pulse small, .muted{font-size:12px;color:var(--text-secondary)}
.scope{flex-wrap:wrap;gap:6px 14px}
.scope b{color:var(--text);font-size:14px}
.pulse {display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-bottom:22px}
.pulse button{background:white;border:1px solid var(--border);border-radius:12px;padding:15px 18px;min-width:0;text-align:left;color:var(--text)}
.pulse button.chosen{border-color:var(--accent);background:#f0f7f1;box-shadow:inset 0 0 0 .5px var(--accent)}
.venue,.foot{justify-content:space-between}
.venue b{font-size:16px}
.summary{margin:10px 0;flex-wrap:wrap;gap:5px}
.summary strong{font-size:24px;letter-spacing:-.5px}
.breadth{margin-left:auto;font-size:12px}
.track{display:block;height:5px;border-radius:5px;background:#e1e8e3;margin:9px 0}
.track i{display:block;height:100%;background:#40836a;border-radius:5px}
.ticker{display:grid;text-align:left;padding:0;color:var(--accent);font-size:13px;line-height:1.5}
.ticker small,.muted{display:block;color:var(--text-secondary);font-size:11px}
.risk{color:#975620}
.switch{font-size:12px;color:var(--accent)}
.trend-view .mode-btn.active{color:white;background:var(--accent)}
.trend-view .refresh-btn{margin-left:auto}
.trend-view :deep(.el-table .cell){line-height:1.5}
@media(max-width:900px){
.pulse button{padding:11px}
.breadth{margin-left:0;width:100%}
.foot,.venue{flex-wrap:wrap;gap:2px}
}
@media(max-width:620px){
.pulse{gap:5px;margin-bottom:14px}
.pulse button{padding:9px 6px}
.pulse small{font-size:10px}
.summary{margin:5px 0}
.summary strong{font-size:17px}
.summary small{display:block;font-size:10px}
.foot span{display:none}
.breadth{font-size:10px}
.track{height:3px}
.trend-view .days-group{max-width:100%;overflow-x:auto}
.trend-view .days-btn{white-space:nowrap;padding:6px 9px}
}
</style>
