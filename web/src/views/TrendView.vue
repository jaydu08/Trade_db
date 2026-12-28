<script setup lang="ts">
import { ref, watch, computed, onMounted, onUnmounted } from 'vue'
import { ElMessage, ElDrawer, ElPagination, ElTable, ElTableColumn, ElTooltip, ElLoadingDirective as vLoading } from 'element-plus'
import api from '../api'
import HeatmapView from './HeatmapView.vue'
import RotationTable, { type SectorRotation } from '../components/RotationTable.vue'
import MarketThemes, { type MarketTheme } from '../components/MarketThemes.vue'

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

interface LongContext {
  quality: 'ok' | 'partial' | 'missing'
  risk_flags?: string[]
  return_120s_pct?: number | null
  return_250s_pct?: number | null
  high_gap_250s_pct?: number | null
  source?: string
  checked_at?: string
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
  tags: string[]
  ex_best_pct?: number
  positive_weeks?: number
  best_day_pct?: number
  residual_z?: number
  return_5s?: number
  relative_rank_change_pp?: number
  volume_ratio?: number
  high_gap_pct?: number
  stage?: string
  coverage?: string
  change?: 'new' | 'changed' | 'ongoing' | 'unknown'
  reasons: string[]
  risk_flags: string[]
  peer_excess_5s_pp?: number
  peer_wins_4w?: number
  defense_pp?: number
  defense_days?: number
  prior_39s_pct?: number
  return_20s_pct?: number
  long_context?: LongContext
  turnover_ratio_basis?: string
}

type TrendMode = 'hot' | 'daily' | 'slow' | 'rotation'
type SlowProfile = 'steady' | 'jump' | 'swing'
const profiles: Record<SlowProfile, string> = { steady: '稳步上行', jump: '跳涨型', swing: '高波动' }
const originalSignals = ['趋势启动', '趋势回调', '独立走强', '独立走弱']
const signalOptions = ['启动观察', '趋势启动', '突破确认', '趋势回调', '回调转强', '独立走强', '持续独强', '独立走弱',
  '趋势破坏', '突破失败', '放量滞涨', '加速过热', '行业退潮']
const allSignals = '全部信号'
const changedSignals = '新增或变化'
const riskSignals = '风险提示'
const changeLabels = { new: '新增', changed: '变化', ongoing: '延续', unknown: '上期不可比' }
interface TrendCacheEntry {
  version?: string
  themes?: MarketTheme[]
  trackedCount?: number
  trackedMissing?: number
  trackedVolume?: number
  trackedPrice?: number
  basis?: string
  lastClose?: boolean
  asof?: string
  pending?: boolean
  valid?: number
  base?: string
  eligible?: number
  sectorLeaders?: Array<{name:string; up:number; count:number; median_pct:number}>
  sectorCoverage?: number
  sectorScored?: number
  steadyCount?: number
  jumpCount?: number
  swingCount?: number
  evaluation?: Array<{ horizon:number; complete:number; incomplete:number; late:number; mean_return_pct:{steady:number; reference:number} }>
  jump?: TrendItem[]
  swing?: TrendItem[]
  signals?: TrendItem[]
  rotation?: SectorRotation
  items: TrendItem[]
  ts: number
}

const markets = ['CN', 'HK', 'US']
const labels: Record<string,string> = {CN:'A 股',HK:'港股',US:'美股'}
const pulse = ref<Record<string,any>>({})
const profile = ref<SlowProfile>('steady')
const signalFilter = ref('')
const extraMetrics = ref(false)
const rotationDays = ref(7)
const broad = ref(true)
const rotationWindows = [3, 7, 14, 30, 60, 90]
function selectProfile(key: SlowProfile) {
  profile.value = key
  signalFilter.value = ''
}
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
function pp(n?: number) {
  return n != null && Number.isFinite(n) ? formatSigned(n, 1) + 'pp' : '—'
}
function changed(row: TrendItem) {
  return row.change === 'new' || row.change === 'changed'
}
function changeLabelFor(row: TrendItem) {
  return row.change ? changeLabels[row.change] : ''
}
function secondaryTags(row: TrendItem) {
  const other = [...new Set([...row.risk_flags, ...row.tags])]
  return other.filter(t => t !== row.stage)
}
const daysOptions = [1, 3, 7, 14, 30, 60, 90, 180]
const activeMode = ref<TrendMode>('hot')
const showingSignals = computed(() => activeMode.value === 'slow' && !!signalFilter.value)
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
const narrativeTrend = ref<TrendItem | null>(null)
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

async function openNarrative(row: NarrativeTarget | TrendItem) {
  narrativeTrend.value = activeMode.value === 'slow' && 'tags' in row ? row : null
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
  if (mode === 'rotation' && broad.value) return `wide:${market}:${rotationDays.value}`
  if (mode === 'rotation') return `hot:${market}:${rotationDays.value}:false`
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
    period_change: mode === 'slow' ? (item.return_60d ?? item.return_pct) : item.return_pct,
    return_20d: item.return_20d,
    return_60d: item.return_60d ?? item.return_pct,
    amount: item.amount ?? 0,
    turnover_rate: item.turnover_rate ?? 0,
    score: item.trend_score ?? 0,
    catalyst_tags: String(item.catalyst_tags || '').split(/[|·]/).map(x=>x.trim())
      .filter(x=>x && !/^(DailyRank|LLM不可用|搜索无结果|暂无新闻催化|一字涨停|涨停板|温和上涨)/i.test(x)).join(' · '),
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
    tags: Array.isArray(item.tags) ? item.tags : [],
    change: item.change, coverage: item.coverage, stage: item.stage,
    risk_flags: Array.isArray(item.risk_flags) ? item.risk_flags : [],
    reasons: Array.isArray(item.reasons) ? item.reasons : [],
    peer_wins_4w: item.peer_wins_4w, peer_excess_5s_pp: item.peer_excess_5s_pp, defense_pp: item.defense_pp,
    defense_days: item.defense_days, prior_39s_pct: item.prior_39s_pct, return_20s_pct: item.return_20s_pct,
    long_context: item.long_context?.quality && item.long_context.quality !== 'missing' &&
      [item.long_context.return_120s_pct, item.long_context.return_250s_pct, item.long_context.high_gap_250s_pct].some(Number.isFinite)
      ? item.long_context : undefined,
    turnover_ratio_basis: item.turnover_ratio_basis,
    ex_best_pct: item.ex_best_pct, positive_weeks: item.positive_weeks, best_day_pct: item.best_day_pct,
    residual_z: item.residual_z, volume_ratio: item.volume_ratio, high_gap_pct: item.high_gap_pct,
    return_5s: item.return_5s, relative_rank_change_pp: item.relative_rank_change_pp,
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

  const hasCachedRows = !!cached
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
    if (mode === 'rotation') {
      endpoint = broad.value ? '/trend/rotation' : '/trend/close'
      params.days = rotationDays.value
    } else if (mode === 'hot') {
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
      version: res.data.version,
      themes: res.data.meta?.[market]?.themes,
      trackedCount: res.data.meta?.[market]?.tracked_count,
      trackedVolume: res.data.meta?.[market]?.counts?.tracked_volume,
      trackedPrice: res.data.meta?.[market]?.counts?.tracked_price_only,
      basis: res.data.meta?.[market]?.price_basis, lastClose: res.data.price_mode==='last_close',
      trackedMissing: res.data.meta?.[market]?.tracked_missing,
      asof: res.data.meta?.[market]?.session_date, pending: res.data.meta?.[market]?.pending,
      valid: res.data.meta?.[market]?.counts?.ranking_pool ?? res.data.meta?.[market]?.counts?.valid, base: res.data.meta?.[market]?.baseline_date,
      eligible: res.data.meta?.[market]?.counts?.eligible,
      sectorCoverage: res.data.meta?.[market]?.sector_coverage ?? res.data.meta?.[market]?.counts?.sector_coverage,
      sectorLeaders: res.data.meta?.[market]?.sector_leaders,
      sectorScored: res.data.meta?.[market]?.counts?.sector_scored,
      steadyCount: res.data.meta?.[market]?.counts?.steady,
      jumpCount: res.data.meta?.[market]?.counts?.jump,
      swingCount: res.data.meta?.[market]?.counts?.swing,
      evaluation: res.data.meta?.[market]?.evaluation,
      rotation: res.data.meta?.[market]?.rotation,
      jump: normalizeTrendItems(market,res.data.jump?.[market]||[],mode),
      signals: Array.isArray(res.data.signals?.[market]) ? normalizeTrendItems(market,res.data.signals[market],mode) : undefined,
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
const profileCounts = computed(() => ({
  steady: currentCache.value?.steadyCount,
  jump: currentCache.value?.jumpCount,
  swing: currentCache.value?.swingCount,
}))
const staged = computed(() => activeMode.value === 'slow' &&
  (currentCache.value?.version === 'slow-8' || !!currentCache.value?.themes || !!currentCache.value?.signals?.some(r => r.stage)))
const changesUnknown = computed(() => !!currentCache.value?.signals?.length &&
  currentCache.value.signals.every(row => row.change === 'unknown'))
const emptyText = computed(() => {
  if (failure.value) return failure.value
  if (currentCache.value?.pending || !currentCache.value) return '同窗口数据不足，暂不排名'
  if (showingSignals.value && !currentCache.value.signals) return '本期暂无信号数据'
  if (showingSignals.value && signalFilter.value === changedSignals && changesUnknown.value)
    return '上期不可比，暂不判断新增或变化'
  return '本期没有符合条件的标的'
})
const signalGroups = computed(() => {
  const rows = currentCache.value?.signals || []
  const labels = new Set([...(staged.value ? signalOptions : originalSignals), ...rows.flatMap(row => row.tags)])
  return [
    { label: allSignals, rows },
    ...(staged.value ? [
      { label: changedSignals, rows: rows.filter(changed) },
      { label: riskSignals, rows: rows.filter(row => row.risk_flags.length) },
    ] : []),
    ...Array.from(labels, label => ({ label, rows: rows.filter(row => row.tags.includes(label)) })),
  ]
})
const currentItems = computed<TrendItem[]>(() => {
  if (showingSignals.value) {
    return (signalGroups.value.find(group => group.label === signalFilter.value)?.rows || [])
      .map((row, i) => ({ ...row, rank: i + 1 }))
  }
  if (activeMode.value === 'slow' && profile.value !== 'steady') return currentCache.value?.[profile.value] || []
  return currentCache.value?.items || []
})
watch([profile,signalFilter,extraMetrics],resetTableState)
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
    if (a[prop] == null) return b[prop] == null ? 0 : 1
    if (b[prop] == null) return -1
    const va = Number(a[prop])
    const vb = Number(b[prop])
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
watch([activeMarket, activeMode, activeDays, rotationDays, broad, live], () => {
  if (activeMode.value !== 'slow') selectProfile('steady')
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
      <div class="mode-group" role="group" aria-label="选择榜单">
        <button class="mode-btn" :class="{ active: activeMode === 'hot' && activeDays===1 }" @click="activeDays=1;activeMode='hot'">当日精选</button>
        <button class="mode-btn" :class="{ active: activeMode === 'hot' && activeDays!==1 }" @click="activeDays=activeDays===1?7:activeDays;activeMode='hot'">热门趋势</button>
        <button class="mode-btn" :class="{ active: activeMode === 'slow' }" @click="activeMode='slow'">慢趋势</button>
        <button class="mode-btn" :class="{ active: activeMode === 'rotation' }" @click="activeMode='rotation'">行业轮动</button>
      </div>
      <template v-if="activeMode==='hot' && activeDays!==1">
        <div class="days-group">
          <button v-for="d in daysOptions.slice(1)" :key="d" class="days-btn" :class="{active: activeDays===d}" @click="activeDays=d">{{ d }}天</button>
        </div>
        <button class="switch" @click="live=!live">{{ live ? '盘中参考 · 切回收盘' : '收盘榜 · 查看盘中' }}</button>
      </template>
      <div v-if="activeMode==='rotation'" class="days-group">
        <button class="days-btn" :class="{active:broad}" @click="broad=true">全市场</button>
        <button class="days-btn" :class="{active:!broad}" @click="broad=false">候选池</button>
      </div>
      <div v-if="activeMode==='rotation'" class="days-group" role="group" aria-label="轮动周期">
        <button v-for="d in rotationWindows" :key="d" class="days-btn" :class="{active: rotationDays===d}" @click="rotationDays=d">{{ d }}天</button>
      </div>
      <template v-if="activeMode==='slow'">
        <div class="days-group" role="group" aria-label="慢趋势分组">
          <template v-for="(title,key) in profiles" :key="key">
            <button v-if="key!=='jump' || !currentCache || currentCache.jumpCount!=null" class="days-btn"
                    :aria-pressed="!showingSignals && profile===key" :class="{active: !showingSignals && profile===key}"
                    @click="selectProfile(key)">{{ title }} {{ profileCounts[key] ?? '—' }}</button>
          </template>
        </div>
        <select v-if="currentCache?.signals || showingSignals" v-model="signalFilter" class="signals" :class="{chosen:showingSignals}" aria-label="按信号查看候选">
          <option value="">按信号查看</option>
          <option v-for="group in signalGroups" :key="group.label" :value="group.label"
                  :disabled="group.label===changedSignals && changesUnknown">
            {{ group.label }} · {{ group.label===changedSignals && changesUnknown ? '—' : group.rows.length }}
          </option>
        </select>
      </template>
      <button v-if="!(activeMode === 'hot' && activeDays === 1) && !(compact && activeMode==='slow')" class="refresh-btn" :disabled="isRefreshingCurrent" @click="fetchTrend(true)">
        {{ isRefreshingCurrent ? '更新中' : '刷新' }}
      </button>
    </div>
    <HeatmapView v-if="activeMode === 'hot' && activeDays === 1" :initial-market="activeMarket" @select-stock="openNarrative" />
    <RotationTable v-else-if="activeMode==='rotation'" :key="makeCacheKey()" :rotation="currentCache?.rotation"
                   :market="labels[activeMarket]" :loading="loading" :failure="failure" />
    <template v-else>
    <div class="scope">
      <b>{{ labels[activeMarket] }} · {{ activeMode==='slow' ? (signalFilter || profiles[profile]) : live ? (currentCache?.lastClose ? '最近收盘' : '盘中参考') : '收盘榜' }}</b>
      <span v-if="currentCache?.asof">{{ currentCache.base ? currentCache.base+' → ' : '' }}{{ currentCache.asof }}{{ currentCache.basis==='qfq'?' · 前复权':'' }}</span>
      <button v-if="compact && activeMode==='slow'" class="refresh-btn" :disabled="isRefreshingCurrent" @click="fetchTrend(true)">{{ isRefreshingCurrent ? '更新中' : '刷新' }}</button>
      <span v-if="showingSignals && currentCache?.signals">展示 {{ totalItems }} 只 · 含慢趋势榜外候选</span>
      <span v-else-if="currentCache?.valid">有效 {{ currentCache.valid }} 只 · {{ activeMode==='slow' ? '合计达标' : '上涨' }} {{ currentCache.eligible }} 只 · 展示 {{ totalItems }} 只</span>
      <span v-if="failure">{{ failure }}</span>
      <span v-else-if="currentCache?.pending">同一窗口的行情不足，暂停排名</span>
      <span v-else-if="!currentCache?.asof">{{ currentCacheAgeText }}</span>
    </div>
    <div v-if="staged && currentCache?.signals" class="scan-shortcuts">
      <button v-for="g in signalGroups.slice(0,3)" :key="g.label" :aria-pressed="signalFilter===g.label"
              :disabled="g.label===changedSignals && changesUnknown"
              :class="{ risk: g.label === riskSignals }" @click="signalFilter = signalFilter === g.label ? '' : g.label">
        {{ g.label }} <b>{{ g.label===changedSignals && changesUnknown ? '—' : g.rows.length }}</b>
      </button>
      <span v-if="changesUnknown">上期不可比，暂不判断新增</span>
      <button v-if="!showingSignals" class="more" :aria-pressed="extraMetrics" @click="extraMetrics = !extraMetrics">{{ extraMetrics ? '收起指标' : '更多指标' }}</button>
    </div>
    <MarketThemes v-if="staged && currentCache?.themes?.length" :themes="currentCache.themes" />
    <div v-if="currentCache?.sectorLeaders?.length" class="sector-line">
      <b>行业同涨</b>
      <span v-for="g in currentCache.sectorLeaders" :key="g.name">{{ g.name }}　<strong class="pct-up">{{ signed(g.median_pct) }}</strong>　{{g.up}} / {{g.count}} 涨</span>
    </div>
    <details class="slow-help" v-if="activeMode==='hot'">
      <summary>{{ live ? '盘中数据如何解读？' : '涨幅、强度与排序口径' }}</summary>
      <p v-if="live">交易中按同一交易日的最新可用价格与前复权基准价比较，更新时刻可能不同。休市时显示最近完整收盘。</p>
      <p v-else>按自然日回溯，休市取前一个交易日。仅展示起止日齐全且上涨的标的，强度按同窗口全部有效样本计算。按本期涨幅排名，评分为同池涨幅百分位。成交额和上榜次数只作参考。剔除自身后有至少 5 只同行，才显示相对同行涨幅。历史收益按前复权计算，收盘价与成交金额保留市场原始单位。缺少复权证据时退出排名。仅覆盖归档样本，长周期可含通过收盘校验的 Yahoo 日线，180 日覆盖较窄。</p>
      <p v-if="!live && currentCache?.valid">行业标签覆盖 {{ currentCache.sectorCoverage ?? '—' }} / {{ currentCache.valid }} 只。行业共振要求组内至少 5 只，超过一半上涨且收益中位数高于零和同池中位数，按中位数取前 3 组。行业同涨仅描述样本，不参与热门榜打分。</p>
    </details>
    <details v-if="showingSignals" class="slow-help">
      <summary>这些信号意味着什么？</summary>
      <p v-if="staged">有新增标签的标的优先，再按风险、确认类信号及异常程度排列。同一标的只列一行，多个信号可重叠。上期不可比时不判断新增。点击股票查看具体依据。</p>
      <p>量比为最近 5 个交易日的成交量中位数除以此前 20 个交易日的中位数。20 日和 60 日涨幅按自然日回溯。</p>
      <p v-if="staged">同行超额比较最近 5 个交易日的涨幅。近 4 段每段 5 个交易日，记录跑赢同行的段数。pp 表示百分点。抗跌表现取近 20 个交易日同池下跌时的日均超额。</p>
      <p v-if="staged"><b>启动观察</b>　温和放量接近前 20 日收盘高点。<b>突破确认</b>　此前启动后守住突破位，收盘不低于突破日。<b>回调转强</b>　前一交易日缩量回调，今天放量收在 20 日线和前三日收盘价上方。</p>
      <p v-if="staged"><b>持续独强</b>　连续 4 段跑赢同行，最近 5 个交易日跑赢至少 2 个百分点且异常度至少 +1σ。<b>风险提示</b>　包括独立走弱、趋势破坏、突破失败、放量滞涨、加速过热和行业退潮。</p>
      <p><b>趋势启动</b>　此前 40 个交易日涨跌在 ±15% 以内，最近 5 个交易日上涨，强度进入同池前 20%，较前 5 日提升至少 25 个分位点。收盘突破此前 20 个交易日高点，量比至少 1.2 倍。</p>
      <p><b>趋势回调</b>　近 60 个自然日上涨且强度进入同池前 30%，距近 60 个交易日收盘高点回落 4% 到 15%。最近 5 个交易日下跌缩量，20 日均线仍高于 60 日均线。</p>
      <p><b>独立走强或走弱</b>　剔除同池和同行影响，最近 5 个交易日累计残差达到 +2σ 且上涨，或达到 −2σ 及以下且下跌。σ 表示波动尺度，缺少可比样本时不判断。还需结合公告核实原因。</p>
    </details>
    <details v-else-if="activeMode === 'slow'" class="slow-help">
      <summary>如何入选？</summary>
      <template v-if="staged">
        <p v-if="currentCache?.trackedCount">近 20 个交易日上榜的 {{currentCache.trackedCount}} 只股票继续跟踪，其中 {{currentCache.trackedVolume ?? 0}} 只仅做价量检查，{{currentCache.trackedPrice ?? 0}} 只仅检查价格，{{currentCache.trackedMissing}} 只缺少可核验数据。离榜补全不影响排名。</p>
        <p>同池强度至少 P60，流动性至少 P20。近 20 个交易日、近 20 和 60 个自然日均须上涨，收盘不低于 20 日线，20 日线高于 60 日线至少 1%，距近 60 个交易日高点回撤不超过 15%。另筛选走势持续性。每组最多展示 10 只。</p>
        <p>强度占 40%，按最近 20 个交易日和此前 39 个交易日分别比较，至少有 5 只其他同行时纳入同行排名。持续性占 30%，稳定性占 20%，相对自身的成交额变化占 10%。绝对成交额用于筛选，机构持仓仅作参考。</p>
        <p>同行超额为近 5 个交易日涨幅减其他同行中位数，单位为百分点（pp）。近 4 段每段 5 个交易日，记录跑赢同行的段数。抗跌表现取近 20 个交易日同池下跌时的日均超额，至少需要 4 天下跌。可比样本不足时留空。</p>
        <p>20 日和 60 日涨幅按自然日回溯，休市取此前交易日。高波动组优先识别深回撤、高波动和集中急涨。其余股票中，去掉最大涨幅日后近 20 个自然日收益不足原来一半的归跳涨型。点击公司名称查看信号依据和已核验的长期复权走势。短期历史收益按前复权计算，收盘价与成交金额保留市场原始单位。缺少复权证据时退出排名。</p>
      </template>
      <template v-else>
      <p>近 40 个交易日最大回撤达到 25%，或近 20 个交易日对数收益均方根达到 4% 且处于同池最高一成，或有至少 3 天涨幅达到 8%，单列高波动。每组展示前 10 只。</p>
      <p v-if="currentCache?.jumpCount!=null">其余标的若剔除最大单日涨幅后，近 20 个自然日累计涨幅低于原来的一半，归为跳涨型。近 20 个交易日每 5 日算一段，观察 4 段里有几段上涨。</p>
      <p v-if="currentCache?.jumpCount!=null">20 / 60 自然日涨幅均须为正，按市值分档连续计分。使用不复权收盘价，基准日休市取此前交易日。</p>
      <p>同池强度至少 P60，流动性至少 P20。P90 表示超过约 90% 的同市场候选。流动性取近 20 个交易日成交额中位数，数据不全时以收盘价乘成交股数估算。收盘价不低于 20 日线，20 日线高于 60 日线至少 1%，距 60 日高点回撤不超过 15%。</p>
      <p>相对强度 30%、持续性 25%、流动性 20%、回撤与波动 15%、机构持仓变化 10%。同行至少 5 只才加入行业比较。持仓数据不足时按其余四项归一，入榜不代表机构正在买入。</p>
      </template>
      <p v-if="currentCache?.valid">行业覆盖 {{currentCache.sectorCoverage}} / {{currentCache.valid}} 只，达标标的中 {{currentCache.sectorScored}} 只计入行业相对强度。</p>
      <template v-if="currentCache?.evaluation?.length">
        <b>上线后对照</b>
        <p>以信号后下一交易日收盘为起点，比较{{ currentCache.jumpCount!=null ? '新旧稳步组' : '稳步组和原评分榜' }}各前 10 只的等权涨跌。观察期可能重叠，未扣交易成本。缺价整期不计。</p>
        <p v-for="stat in currentCache.evaluation" :key="stat.horizon">{{ stat.horizon }} 个交易日 ·
          <template v-if="stat.complete">{{ stat.complete }} 期 · 稳步组 {{ signed(stat.mean_return_pct.steady) }} · {{ currentCache.jumpCount!=null ? '旧稳步组' : '原榜' }} {{ signed(stat.mean_return_pct.reference) }}</template>
          <template v-else>尚无完整样本</template>
          <span v-if="stat.incomplete || stat.late"> · 缺数或迟到 {{ stat.incomplete + stat.late }} 期</span>
        </p>
      </template>
    </details>
    <el-table :key="makeCacheKey()+profile+signalFilter+extraMetrics" :class="{'slow-board':activeMode==='slow'}" :empty-text="emptyText" :data="pagedItems" v-loading="loading" size="small" @sort-change="handleSortChange">
      <el-table-column v-if="!compact" prop="rank" label="#" width="40" />
      <el-table-column label="标的 / 公司资料" :min-width="compact ? (staged ? 113 : 128) : activeMode==='slow' ? 136 : 152">
        <template #default="{ row }">
          <button class="ticker" :title="row.sector_detail" @click="openNarrative(row)"><b>{{ row.name || row.symbol }} ↗</b><small>{{ row.symbol }} {{ row.sector }}</small><small v-if="compact && activeMode==='slow'">收盘 {{ row.price ? row.price.toFixed(2) : '—' }}</small></button>
          <template v-if="!staged"><template v-for="tag in row.tags" :key="tag"><span v-if="tag!==signalFilter" class="signal-tag">{{ tag }}</span></template></template>
        </template>
      </el-table-column>
      <el-table-column v-if="staged" label="阶段 / 风险" :min-width="compact ? 108 : 145">
        <template #default="{row}">
          <div :title="row.reasons.join(' · ')">
            <b :class="{risk:row.risk_flags.includes(row.stage)}">{{ row.stage || '—' }}</b>
            <span v-if="changed(row)" class="signal-tag">{{ changeLabelFor(row) }}</span>
            <small v-else-if="showingSignals && row.change==='ongoing'" class="muted">延续</small>
            <div v-if="secondaryTags(row).length" class="sub-tags">
              <span v-for="tag in secondaryTags(row)" :key="tag" :class="{risk:row.risk_flags.includes(tag)}">{{ tag }}</span>
            </div>
          </div>
        </template>
      </el-table-column>
      <el-table-column v-if="staged" label="同行超额" prop="peer_excess_5s_pp" width="93" sortable="custom">
        <template #default="{row}">
          <small v-if="row.peer_excess_5s_pp==null" class="muted" title="需要已核验行业和至少 5 只同窗可比同行">{{ row.sector ? '同行不足' : '行业待核' }}</small>
          <b v-else :class="pctClass(row.peer_excess_5s_pp)">{{ pp(row.peer_excess_5s_pp) }}</b>
          <small v-if="row.peer_wins_4w!=null" class="muted">跑赢 {{row.peer_wins_4w}}/4 段</small>
        </template>
      </el-table-column>
      <el-table-column v-if="!compact || activeMode!=='slow'" :label="activeMode==='hot' && live ? '现价':'收盘价'" :width="activeMode==='slow'?72:84" align="right">
        <template #default="{ row }">{{ row.price ? row.price.toFixed(2) : '—' }}</template>
      </el-table-column>
      <el-table-column v-if="showingSignals || staged" label="5日涨跌" prop="return_5s" width="92" sortable="custom">
        <template #default="{row}"><b :class="pctClass(row.return_5s)">{{ signed(row.return_5s) }}</b></template>
      </el-table-column>
      <el-table-column v-if="showingSignals" label="5日异常度" prop="residual_z" min-width="114" sortable="custom">
        <template #default="{row}"><b :title="row.residual_z==null ? '需要连续历史和有效同行对照' : undefined" :class="pctClass(row.residual_z)">{{ row.residual_z!=null ? formatSigned(row.residual_z)+'σ' : '—' }}</b></template>
      </el-table-column>
      <el-table-column prop="period_change" :label="changeLabel()" :width="activeMode==='slow' ? 90 : activeDays === 180 ? 110 : 96" sortable="custom">
        <template #default="{ row }">
          <span :class="pctClass(row.period_change)">
            {{ row.period_change!=null ? formatSigned(row.period_change,1)+'%' : activeMode==='slow' ? '历史不足' : '—' }}
          </span>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode === 'slow'" prop="return_20d" label="20日涨幅" width="90" sortable="custom">
        <template #default="{ row }">
          <span :class="pctClass(row.return_20d)">
            {{ row.return_20d!=null ? formatSigned(row.return_20d,1)+'%' : '—' }}
          </span>
        </template>
      </el-table-column>
      <el-table-column v-if="staged" label="抗跌表现" prop="defense_pp" width="94" sortable="custom">
        <template #default="{row}">{{ pp(row.defense_pp) }}</template>
      </el-table-column>
      <template v-if="showingSignals">
        <el-table-column label="距高点" prop="high_gap_pct" min-width="98" sortable="custom">
          <template #default="{row}">{{ signed(row.high_gap_pct) }}</template>
        </el-table-column>
        <el-table-column label="量比" prop="volume_ratio" min-width="85" sortable="custom">
          <template #default="{row}">{{ row.volume_ratio!=null ? row.volume_ratio.toFixed(2)+'×' : '—' }}</template>
        </el-table-column>
        <el-table-column label="5日强度变化" prop="relative_rank_change_pp" min-width="128" sortable="custom">
          <template #default="{row}">{{ row.relative_rank_change_pp!=null ? formatSigned(row.relative_rank_change_pp,1)+' 分位点' : '—' }}</template>
        </el-table-column>
      </template>
      <template v-else>
      <el-table-column v-if="activeMode==='slow' && currentCache?.jumpCount!=null && (!staged || extraMetrics || profile==='jump')" label="去最大日" prop="ex_best_pct" width="92" sortable="custom">
        <template #default="{row}">
          <span :class="pctClass(row.ex_best_pct)">{{ signed(row.ex_best_pct) }}</span>
          <small v-if="row.best_day_pct!=null" class="muted">单日 {{ signed(row.best_day_pct) }}</small>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow'" label="近20日" width="94">
        <template #default="{row}"><svg v-if="row.spark.length>1" viewBox="0 0 84 29" width="84" height="29" role="img" aria-label="近20个交易日收盘走势"><path :d="pathFor(row.spark)" fill="none" stroke="var(--accent)" stroke-width="1.7"/></svg><span v-else>—</span></template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow' || !live" label="同池强度" prop="strength" width="96" sortable="custom">
        <template #default="{row}"><b>{{ row.strength!=null ? 'P'+row.strength.toFixed(0) : '—' }}</b>
          <small class="muted" v-if="row.excess!=null">{{ row.excess>0?'+':'' }}{{row.excess.toFixed(1)}}pp</small>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='slow'" label="40日回撤" width="90" prop="dd" sortable="custom">
        <template #default="{row}">{{row.dd!=null ? (row.dd*100).toFixed(1)+'%' : '—'}}</template>
      </el-table-column>
      <template v-if="!staged || extraMetrics">
      <el-table-column prop="score" label="评分" :width="activeMode==='slow'?62:78" sortable="custom">
        <template #default="{row}"><b>{{ row.score.toFixed(1) }}</b></template>
      </el-table-column>
      <el-table-column prop="market_cap" label="市值" :width="activeMode==='slow'?95:113" sortable="custom">
        <template #default="{row}">{{ formatCap(row.market_cap, row.market) }}</template>
      </el-table-column>
      <el-table-column prop="amount" label="成交额" :width="activeMode==='slow'?101:115" sortable="custom">
        <template #default="{row}">{{formatAmount(row.amount,row.market)}}</template>
      </el-table-column>
      <el-table-column :label="activeMode==='slow'?'趋势特征':'上榜记录与线索'" :min-width="activeMode==='slow'?145:172">
        <template #default="{row}">
          <span v-if="activeMode==='slow'"><b class="risk" v-if="row.flags.length">{{ row.flags.join(' · ') }}<br/></b>站上均线 {{row.above_days}}/20 日<small class="muted"><span v-if="row.positive_weeks!=null">{{ row.positive_weeks }}/4 段涨 · </span>流动性 P{{ row.liquidity?.toFixed(0) }}</small></span>
          <span v-else>{{ row.sector_excess_pp!=null ? '相对同行 '+(row.sector_excess_pp>0?'+':'')+row.sector_excess_pp.toFixed(1)+' 个百分点' : '' }}<br v-if="row.sector_excess_pp!=null && row.catalyst_tags"/>{{ row.catalyst_tags || (row.sector_excess_pp==null ? '—' : '') }}</span>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='hot'" prop="days_on_list" label="入池天数" width="100" sortable="custom"/>
      <el-table-column label="筹码证据" :min-width="activeMode==='slow'?112:140" prop="capital_signal_score" sortable="custom">
        <template #default="{row}">
          <el-tooltip v-if="chipItems(row).length" :content="chipItems(row).map(x=>(x.tooltip||x.label)+' '+(x.asof||'')).join(' · ')" placement="top">
            <div class="chip-wrap"><span v-for="item in visibleChipItems(row)" :key="item.label" class="capital-chip" :class="chipClass(item)">{{ item.label }} {{item.value}}</span></div>
          </el-tooltip>
          <small class="muted" v-if="activeMode==='slow'">{{staged ? (chipItems(row).length?'仅作参考':'暂无核验') : row.inst_used?'持仓已计分':'持仓未计分'}}</small>
          <small v-else-if="!chipItems(row).length" class="muted">暂无核验</small>
        </template>
      </el-table-column>
      <el-table-column v-if="activeMode==='hot' && live" label="价格日期" width="110" prop="price_date"/>
      </template>
      </template>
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
      <section v-if="narrativeTrend?.stage" class="trend-detail">
        <p v-if="narrativeTrend.coverage==='price_volume_only'">离榜跟踪 · 依据连续价量识别风险，补充指标仅供对照。</p>
        <p v-if="narrativeTrend.coverage==='price_only'">离榜跟踪 · 依据前复权价格识别风险，补充指标仅供对照。</p>
        <h3>{{ narrativeTrend.stage }} <span>{{ changeLabelFor(narrativeTrend) }}</span></h3>
        <p v-if="narrativeTrend.risk_flags.length" class="risk">风险提示　{{ narrativeTrend.risk_flags.join(' · ') }}</p>
        <p v-for="reason in narrativeTrend.reasons" :key="reason">{{ reason }}</p>
        <p v-if="narrativeTrend.return_20s_pct != null && narrativeTrend.prior_39s_pct != null">
          前 39 交易日 {{ signed(narrativeTrend.prior_39s_pct) }} · 近 20 交易日 {{ signed(narrativeTrend.return_20s_pct) }}
        </p>
        <p v-if="narrativeTrend.peer_excess_5s_pp != null">
          近 5 交易日相对同行 {{ pp(narrativeTrend.peer_excess_5s_pp) }}<span v-if="narrativeTrend.peer_wins_4w != null"> · 近 4 段跑赢 {{ narrativeTrend.peer_wins_4w }} 段</span>
        </p>
        <p v-if="narrativeTrend.defense_pp != null">近 20 交易日中，同池下跌时日均超额 {{ pp(narrativeTrend.defense_pp) }}<span v-if="narrativeTrend.defense_days"> · {{ narrativeTrend.defense_days }} 个下跌日</span></p>
        <p v-if="narrativeTrend.turnover_ratio_basis && narrativeTrend.volume_ratio != null">
          近 20 个交易日成交额中位数为前 20 日的 {{ narrativeTrend.volume_ratio.toFixed(2) }} 倍{{ narrativeTrend.turnover_ratio_basis === 'price_volume_proxy' ? '（按收盘价和成交股数估算）' : '' }}
        </p>
        <template v-if="narrativeTrend.long_context">
          <h3>复权走势 <span>仅作背景</span></h3>
          <div class="long-metrics">
            <span v-if="narrativeTrend.long_context.return_120s_pct != null">120 交易日 {{ signed(narrativeTrend.long_context.return_120s_pct) }}</span>
            <span v-if="narrativeTrend.long_context.return_250s_pct != null">250 交易日 {{ signed(narrativeTrend.long_context.return_250s_pct) }}</span>
            <span v-if="narrativeTrend.long_context.high_gap_250s_pct != null">距 250 日高点 {{ signed(narrativeTrend.long_context.high_gap_250s_pct) }}</span>
          </div>
          <p v-if="narrativeTrend.long_context.risk_flags?.length" class="risk">{{ narrativeTrend.long_context.risk_flags.join(' · ') }}</p>
          <small>{{ narrativeTrend.long_context.source }}<span v-if="narrativeTrend.long_context.checked_at"> · 核验于 {{ formatDate(narrativeTrend.long_context.checked_at) }}</span></small>
        </template>
      </section>
      <div v-loading="narrativeLoading" class="narrative-panel">
        <p class="narrative-note">公司资料与行情榜分开更新。行业可能由规则推断，价格变化的原因需查证。</p>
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
.signals{font:inherit;font-size:13px;padding:6px 8px;border-radius:var(--radius);color:var(--accent);background:white;border:1px solid var(--border);cursor:pointer}
.signals.chosen{background:var(--bg-hover);border-color:var(--accent)}
.signal-tag{display:inline-block;font-size:11px;border-radius:4px;padding:1px 5px;margin:2px 4px 0 0;color:var(--accent);background:var(--bg-hover)}
.sub-tags,.scan-shortcuts,.long-metrics{display:flex;flex-wrap:wrap;align-items:baseline;gap:2px 10px}
.sub-tags{font-size:12px;color:var(--text-secondary)}
.slow-board b + .signal-tag{margin:0 0 0 4px}
.scan-shortcuts{font-size:12px;color:var(--text-secondary);margin:6px 0;gap:4px 12px}
.scan-shortcuts button{font-size:inherit;color:var(--accent);padding:4px 6px;border-radius:4px}
.scan-shortcuts button.risk{color:#975620}
.scan-shortcuts button:disabled{color:var(--text-secondary);cursor:default}
.scan-shortcuts button[aria-pressed=true]{background:var(--bg-hover);box-shadow:inset 0 0 0 1px var(--border)}
.scan-shortcuts .more{margin-left:auto}
.trend-detail{background:var(--bg-hover);border-radius:var(--radius);padding:10px 12px;margin-bottom:12px;font-size:13px;line-height:1.7}
.trend-detail h3{font-size:14px;margin:0 0 4px}
.trend-detail p + h3{margin-top:8px}
.trend-detail h3 span,.trend-detail small{font-size:12px;font-weight:400;color:var(--text-secondary)}
.trend-view .mode-btn.active{color:white;background:var(--accent)}
.trend-view .refresh-btn{margin-left:auto}
.trend-view :deep(.el-table .cell){line-height:1.5}
.trend-view :deep(.slow-board .cell){padding-inline:5px}
.trend-view :deep(.slow-board .chip-wrap){flex-wrap:wrap;gap:3px}
@media(max-width:900px){
.pulse button{padding:11px}
.breadth{margin-left:0;width:100%}
.foot,.venue{flex-wrap:wrap;gap:2px}
}
@media(max-width:620px){
.scan-shortcuts{gap:4px}
.scan-shortcuts button{padding:4px}
.sub-tags{font-size:11px;gap:1px 5px}
.toolbar{gap:8px;margin-bottom:12px}
.mode-group{width:100%}
.mode-btn{white-space:nowrap;flex:1;padding:6px 2px}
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
