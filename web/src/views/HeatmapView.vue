<script setup lang="ts">
import { ref, onMounted, onUnmounted, watch, computed } from "vue"
import { ElMessage, ElDatePicker, ElTable, ElTableColumn, ElLoadingDirective as vLoading } from "element-plus"
import api from "../api"

interface HeatmapItem {
  rank: number
  symbol: string
  raw_symbol?: string
  name: string
  close: number
  change_pct: number
  amount: number
  market_cap: number
  catalyst_tags: string
  catalyst_event?: {
    title: string
    summary_zh?: string
    discovery?: 'deepseek_search'
    date: string
    url: string
    source: string
    kind: string
  } | null
  industry_label?: string
  trend_score?: number
  signal_strength?: number
  days_on_list?: number
  price_date?: string
  relative_strength_pct?: number | null
  relative_strength_basis?: string
  peer_excess_pp?: number | null
  peer_sector?: string
  peer_count?: number
  strategy_version?: string
}

const markets = ["CN", "HK", "US"]
const trendWindows = [1, 3, 7, 30, 90, 180]
const props = defineProps<{ initialMarket?: string }>()
const activeMarket = ref(props.initialMarket || "CN")
const compactScreen = window.matchMedia('(max-width: 620px)')
const compact = ref(compactScreen.matches)
function syncScreen() { compact.value = compactScreen.matches }
onMounted(() => compactScreen.addEventListener('change', syncScreen))
onUnmounted(() => compactScreen.removeEventListener('change', syncScreen))
const selectedMonth = ref(`${new Date().getFullYear()}-${String(new Date().getMonth() + 1).padStart(2, '0')}`)
const selectedDate = ref("")
const archiveDates = ref<Record<string,string>>({})
const expected = ref('')
const message = ref('')
let comparisonRequestId=0
const tradingDays = ref<string[]>([])
const items = ref<HeatmapItem[]>([])
const peerRanked = computed(() => items.value.some(i => ['daily-7','daily-8'].includes(i.strategy_version || '')))
const hasRelative = computed(() => peerRanked.value || items.value.some(i => i.peer_excess_pp != null))
const boardSource = ref('')
const trendItems = ref<HeatmapItem[]>([])
const trendDays = ref(1)
const loading = ref(false)
const trendLoading = ref(false)
const showComparison = ref(false)
const emit = defineEmits<{ (e: 'select-stock', row: { symbol: string; name: string; market: string; catalyst_tags: string }): void }>()
let calendarRequestId = 0
let boardRequestId = 0

const trendQuota = computed(() => activeMarket.value === "HK" ? 7 : 10)
const quotaText = computed(() => activeMarket.value === "HK" ? "Top7" : "Top10")
const trendQuotaRule = computed(() => {
  if (activeMarket.value === "CN") return "3 Large + 4 Mid + 3 Small"
  if (activeMarket.value === "HK") return "3 Large + 3 Mid + 1 Small"
  return "3 Large + 5 Mid + 2 Small"
})

async function fetchTradingDays(month?: string):Promise<void> {
  const m = month || selectedMonth.value
  if (!m) return
  selectedMonth.value = m
  ++boardRequestId
  ++comparisonRequestId
  loading.value=false
  showComparison.value=false
  selectedDate.value=''
  items.value=[]
  message.value=''
  boardSource.value=''
  trendItems.value=[]
  trendLoading.value=false
  tradingDays.value=[]
  const requestId = ++calendarRequestId
  try {
    const res = await api.get("/trading-days", { params: { month: m, market: activeMarket.value, by_session:true } })
    if (requestId !== calendarRequestId) return
    if(!month && !res.data.days?.length && res.data.latest && !res.data.latest.startsWith(m)){
      return await fetchTradingDays(res.data.latest.slice(0,7))
    }
    tradingDays.value = res.data.days || []
    archiveDates.value=res.data.archive_dates||{}
    expected.value=res.data.expected
    if(!tradingDays.value.length) message.value='所选月份暂无有效交易日归档'
    selectedDate.value = tradingDays.value[tradingDays.value.length - 1] || ''
    items.value = []
    boardSource.value = ''
    await fetchHeatmap()
  } catch { if(requestId===calendarRequestId) message.value="交易日历加载失败" }
}

async function fetchHeatmap() {
  if (!selectedDate.value) return
  message.value=''
  items.value=[]
  boardSource.value=''
  const requestId = ++boardRequestId
  loading.value = true
  try {
    const res = await api.get("/heatmap", {
      params: { date: archiveDates.value[selectedDate.value] || selectedDate.value, market: activeMarket.value }
    })
    if (requestId === boardRequestId) { items.value = res.data.items || []; boardSource.value = res.data.board_source || '' }
  } catch {
    if (requestId === boardRequestId) message.value = "日榜加载失败，请重新选择交易日"
  } finally {
    if (requestId === boardRequestId) loading.value = false
  }
}

async function fetchTrendPush() {
  if (!selectedDate.value) return
  const requestId=++comparisonRequestId
  trendLoading.value = true
  try {
    const res = await api.get("/heatmap/trend-push", {
      params: { date: archiveDates.value[selectedDate.value] || selectedDate.value, days: trendDays.value, market: activeMarket.value },
      timeout: 60000,
    })
    if(requestId!==comparisonRequestId) return
    trendItems.value = res.data.items || []
  } catch (e: any) {
    if(requestId!==comparisonRequestId) return
    trendItems.value = []
    ElMessage.error(e?.response?.data?.detail || "加载Trend算法榜失败")
  } finally {
    if(requestId===comparisonRequestId) trendLoading.value = false
  }
}

function fetchBoth() {
  fetchHeatmap()
  if (showComparison.value) fetchTrendPush()
}

function isDisabledDate(date: Date) {
  const dateStr = `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}-${String(date.getDate()).padStart(2, '0')}`
  return !tradingDays.value.includes(dateStr)
}

function formatAmount(v: number, market = activeMarket.value) {
  if (!v) return "-"
  const unit = market === "US" ? "美元" : market === "HK" ? "港币" : "元"
  if (v >= 1e8) return (v / 1e8).toFixed(1) + "亿" + unit
  if (v >= 1e4) return (v / 1e4).toFixed(0) + "万" + unit
  return v.toFixed(0) + unit
}

function formatCap(v: number, market = activeMarket.value) {
  if (!v) return "-"
  const unit = market === "US" ? "亿美元" : market === "HK" ? "亿港币" : "亿"
  if (v >= 10000) return (v / 10000).toFixed(2) + "万" + unit
  if (v >= 1000) return v.toFixed(0) + unit
  if (v >= 100) return v.toFixed(1) + unit
  return v.toFixed(2) + unit
}

function pctClass(v: number) {
  return v > 0 ? "pct-up" : v < 0 ? "pct-down" : ""
}

function formatPct(v: number) {
  if (v == null || !Number.isFinite(Number(v))) return '—'
  return `${v > 0 ? "+" : ""}${Number(v).toFixed(2)}%`
}

function excess(value?: number | null) {
  if (value == null || !Number.isFinite(value)) return '—'
  return (value > 0 ? '+' : '') + value.toFixed(1) + 'pp'
}

function comparisons(row: HeatmapItem) {
  const market = row.relative_strength_pct != null
    ? '相对' + (row.relative_strength_basis || '市场基准') + ' ' + excess(row.relative_strength_pct)
    : '基准暂无可比数据'
  const industry = row.peer_excess_pp != null
    ? '相对' + (row.peer_sector || '同行') + (row.peer_count ? '其他 ' + row.peer_count + ' 只' : '') + ' ' + excess(row.peer_excess_pp)
    : '同行暂无可比数据'
  return market + ' · ' + industry + '。pp 表示百分点。'
}

const benchmark = computed(() => items.value.find(row => row.relative_strength_basis)?.relative_strength_basis || '当日基准')

function formatDate(v?: string) {
  return v ? String(v).slice(0, 10) : "-"
}

function rowTags(row: HeatmapItem) {
  return (row.catalyst_tags || '').split(/[|·]/).map(x=>x.trim())
    .filter(x=>x && !/^(DailyRank|LLM不可用|搜索无结果|暂无新闻催化|一字涨停|涨停板|温和上涨)/i.test(x)).join(' · ')
}

function eventTitle(row: HeatmapItem) {
  const title = row.catalyst_event?.title || ''
  if (!row.name || !title.startsWith(row.name)) return title
  const short = title.slice(row.name.length).replace(/^[：: ]+/, '')
  if (short.length <= 5 || !/^[：: ]/.test(title.slice(row.name.length))) return title
  if (short.startsWith(row.name)) {
    const topic = short.slice(row.name.length).replace(/^(?:控股)?(?:股份)?有限公司关于|^关于/, '')
    if (topic.length >= 6) return topic
  }
  return short
}

function fallbackInfo(row: HeatmapItem) {
  const sector = row.peer_sector || row.industry_label || ''
  if (!hasRelative.value && row.relative_strength_pct != null && row.relative_strength_basis) {
    return [sector, '相对' + row.relative_strength_basis + ' ' + excess(row.relative_strength_pct)].filter(Boolean).join(' · ')
  }
  return sector || '—'
}

function handleDateChange(val: string) {
  if(!val)return
  ++comparisonRequestId
  selectedDate.value = val
  showComparison.value = false
  fetchBoth()
}

onMounted(() => fetchTradingDays())

watch(activeMarket, () => {
  ++boardRequestId
  items.value = []
  selectedDate.value = ''
  fetchTradingDays()
})
watch(() => props.initialMarket, (value) => { if (value && value !== activeMarket.value) activeMarket.value = value })
watch(trendDays, () => { if (showComparison.value) fetchTrendPush() })
watch(showComparison, (visible) => { if (visible) fetchTrendPush() })
</script>

<template>
  <div class="heatmap-view">
    <div class="toolbar">
      <div v-if="!props.initialMarket" class="tab-group market-tabs">
        <button
          v-for="m in markets" :key="m"
          class="tab-btn" :class="{ active: activeMarket === m }"
          @click="activeMarket = m"
        >{{ m }}</button>
      </div>
      <el-date-picker
        :model-value="selectedDate"
        type="date" :clearable="false"
        format="YYYY-MM-DD"
        value-format="YYYY-MM-DD"
        placeholder="选择日期"
        size="small"
        :disabled-date="isDisabledDate"
        @update:model-value="handleDateChange"
        style="width: 150px"
      />
      <input v-model="selectedMonth" type="month" aria-label="选择日榜月份" @change="fetchTradingDays(selectedMonth)" />
      <span v-if="message">{{message}}</span>
      <span v-else-if="boardSource" class="board-hint">{{ boardSource === 'tg_selected_snapshot' ? '与 TG 共用选股快照' : '历史 Heatmap 选股快照，未必与当日 TG 一致' }} · 可按日期回看</span>
      <button v-if="boardSource && boardSource !== 'tg_selected_snapshot'" class="compare-toggle" @click="showComparison = !showComparison">{{ showComparison ? '收起算法对照' : '查看分层算法对照' }}</button>
      <div v-if="showComparison" class="days-group">
        <span class="days-label">Trend窗口</span>
        <button
          v-for="d in trendWindows"
          :key="d"
          class="days-btn"
          :class="{ active: trendDays === d }"
          @click="trendDays = d"
        >{{ d }}天</button>
      </div>
    </div>

    <div class="compare-grid" :class="{ 'single-board': !showComparison }">
      <section class="panel-card heatmap-panel">
        <div class="panel-head">
          <div>
            <h2>当日分层精选</h2>
            <p>交易日 {{ selectedDate || '—' }} <span v-if="archiveDates[selectedDate] && selectedDate!==archiveDates[selectedDate]"> · 北京归档 {{archiveDates[selectedDate]}}</span><span v-if="boardSource"> · {{ boardSource === 'tg_selected_snapshot' ? '当日 TG 选股快照' : '历史 Heatmap 选股快照' }}</span></p>
          </div>
          <span class="count-pill">{{ items.length }}只</span>
        </div>

        <details v-if="peerRanked" class="daily-rules">
          <summary>按市值分层 · 相对同行和{{ benchmark }}的表现</summary>
          <p>超额按涨跌幅相减，单位为百分点（pp）。每只股票至少有 5 只其他同行可比，才合并计算相对同行中位数和基准的超额。同行不足时仅看基准，缺基准时以自身涨幅替代基准超额。</p>
        </details>
        <el-table :empty-text="message || '暂无当日精选'" :data="items" v-loading="loading" size="small" class="compact-table">
          <el-table-column v-if="!compact" prop="rank" label="#" width="42" align="center" />
          <el-table-column :label="compact ? '标的 / 资料' : '标的'" :min-width="compact ? 90 : 125">
            <template #default="{ row }">
              <button v-if="compact" class="stock-cell profile-link" @click="emit('select-stock', { symbol: row.raw_symbol || row.symbol, name: row.name, market: activeMarket, catalyst_tags: '' })">
                <span class="symbol">{{ row.symbol }} ↗</span>
                <span class="name">{{ row.name }}</span>
                <small class="amount-mobile">成交 {{ formatAmount(row.amount, activeMarket) }}</small>
              </button>
              <div v-else class="stock-cell">
                <span class="symbol">{{ row.symbol }}</span>
                <span class="name">{{ row.name }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column v-if="!compact" label="公司" width="76">
            <template #default="{ row }">
              <button class="profile-link" @click="emit('select-stock', { symbol: row.raw_symbol || row.symbol, name: row.name, market: activeMarket, catalyst_tags: '' })">了解 ↗</button>
            </template>
          </el-table-column>
          <el-table-column v-if="!compact" label="收盘价" width="88" align="right">
            <template #default="{ row }">{{ row.close ? Number(row.close).toFixed(2) : '-' }}</template>
          </el-table-column>
          <el-table-column :label="compact ? '收盘 / 涨幅' : '涨幅'" :width="compact ? 81 : 78" align="right">
            <template #default="{ row }">
              <div v-if="compact">{{ row.close ? Number(row.close).toFixed(2) : '—' }}</div>
              <span :class="pctClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
              <small v-if="compact" class="amount-mobile">市值 {{ formatCap(row.market_cap, activeMarket) }}</small>
            </template>
          </el-table-column>
          <el-table-column v-if="hasRelative && !compact" label="同行 / 基准超额" width="122" align="right">
            <template #default="{ row }">
              <div class="metric-stack" :title="comparisons(row)">
                <span :class="row.peer_excess_pp == null ? '' : pctClass(row.peer_excess_pp)">{{ excess(row.peer_excess_pp) }}</span>
                <span>{{ excess(row.relative_strength_pct) }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column v-if="!compact" label="成交/市值" width="122" align="right">
            <template #default="{ row }">
              <div class="metric-stack">
                <span>{{ formatAmount(row.amount, activeMarket) }}</span>
                <span>{{ formatCap(row.market_cap, activeMarket) }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column :min-width="compact ? 122 : 230">
            <template #header>
              <span title="交易日及之前 4 个自然日，截止当地收盘。仅列相关报道或公告，无法据此确定涨跌原因。">近期事件 · 近 5 天</span>
            </template>
            <template #default="{ row }">
              <a v-if="row.catalyst_event" class="event-link" target="_blank" rel="noopener noreferrer"
                 :href="row.catalyst_event.url" :title="row.catalyst_event.title">
                <span v-if="row.catalyst_event.summary_zh?.trim()" class="event-summary">
                  <em>摘要</em>{{ row.catalyst_event.summary_zh.trim() }}
                </span>
                <span v-else>{{ eventTitle(row) }}</span>
                <small>{{ row.catalyst_event.date.slice(5) }} · {{ row.catalyst_event.source }} ↗</small>
              </a>
              <div v-else class="event-empty">
                <span>{{ fallbackInfo(row) }}</span><small>暂无可核实事件</small>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </section>

      <section v-if="showComparison" class="panel-card trend-panel">
        <div class="panel-head">
          <div>
            <h2>历史算法对照</h2>
            <p>{{ selectedDate || "-" }} · {{ trendDays }}天窗口 · {{ quotaText }} · {{ trendQuotaRule }} · 非当前主榜</p>
          </div>
          <span class="count-pill accent">{{ trendItems.length }}/{{ trendQuota }}</span>
        </div>

        <el-table :data="trendItems" v-loading="trendLoading" size="small" class="compact-table">
          <el-table-column prop="rank" label="#" width="42" align="center" />
          <el-table-column label="标的" min-width="138" show-overflow-tooltip>
            <template #default="{ row }">
              <div class="stock-cell">
                <span class="symbol">{{ row.symbol }}</span>
                <span class="name">{{ row.name }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column :label="`${trendDays}天`" width="78" align="right">
            <template #default="{ row }">
              <span :class="pctClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="市值/分数" width="122" align="right">
            <template #default="{ row }">
              <div class="metric-stack">
                <span>{{ formatCap(row.market_cap, activeMarket) }}</span>
                <span>分 {{ row.trend_score ? row.trend_score.toFixed(1) : "-" }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column label="主线/价格日" min-width="164" show-overflow-tooltip>
            <template #default="{ row }">
              <div class="trend-meta">
                <span class="catalyst-text">{{ rowTags(row) || row.industry_label || '—' }}</span>
                <span>{{ formatDate(row.price_date) }} · {{ row.days_on_list || 1 }}d</span>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </section>
    </div>
  </div>
</template>

<style scoped>
.heatmap-view { max-width: 1560px; }
.toolbar {
  display: flex;
  align-items: center;
  gap: 12px;
  margin-bottom: 16px;
  flex-wrap: wrap;
}
.tab-group, .days-group {
  display: flex;
  align-items: center;
  gap: 2px;
  background: var(--bg-hover);
  border-radius: var(--radius);
  padding: 2px;
}
.tab-btn, .days-btn {
  padding: 5px 11px;
  font-size: 13px;
  border-radius: 4px;
  color: var(--text-secondary);
  transition: all 0.15s;
}
.tab-btn.active, .days-btn.active {
  background: white;
  color: var(--text);
  font-weight: 600;
  box-shadow: 0 1px 2px rgba(0,0,0,0.06);
}
.days-label {
  padding: 0 8px;
  font-size: 12px;
  color: var(--text-secondary);
  font-weight: 700;
}
.compare-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
  gap: 16px;
  align-items: start;
}
.compare-grid.single-board { grid-template-columns: minmax(0, 1fr); }
.board-hint { color: var(--text-secondary); font-size: 12px; }
.daily-rules { color: var(--text-secondary); font-size: 12px; margin-bottom: 10px; line-height: 1.65; }
.daily-rules summary { cursor: pointer; }
.toolbar input[type="month"]{border:1px solid var(--border);border-radius:6px;padding:5px 7px;background:white;font:inherit;font-size:12px;color:var(--text)}
.compare-toggle, .profile-link { color: var(--el-color-primary); cursor: pointer; font-size: 12px; }
.panel-card {
  min-width: 0;
  padding: 14px;
  border: 1px solid var(--border);
  border-radius: 14px;
  background: linear-gradient(180deg, #fff 0%, #fbfbfa 100%);
  box-shadow: 0 1px 2px rgba(0,0,0,0.03);
}
.trend-panel {
  background: linear-gradient(180deg, #fffaf0 0%, #fbfbfa 88%);
}
.panel-head {
  min-height: 46px;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 12px;
}
.panel-head h2 {
  margin: 0 0 4px;
  font-size: 16px;
  line-height: 1.25;
}
.panel-head p {
  margin: 0;
  font-size: 12px;
  color: var(--text-secondary);
}
.count-pill {
  flex: 0 0 auto;
  padding: 3px 8px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 700;
  color: var(--text-secondary);
  background: var(--bg-hover);
}
.count-pill.accent {
  color: #8a4b00;
  background: rgba(245, 158, 11, 0.14);
}
.compact-table :deep(.el-table__cell) { padding: 7px 0; }
.stock-cell, .metric-stack, .trend-meta {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}
.symbol {
  font-weight: 700;
  color: var(--text);
  line-height: 1.15;
}
.name, .metric-stack span:nth-child(2), .trend-meta span:nth-child(2) {
  font-size: 12px;
  color: var(--text-secondary);
  line-height: 1.2;
}
.amount-mobile { display:block; color:var(--text-secondary); font-size:10px; line-height:1.4; }
.event-link, .event-empty { display: block; font-size: 13px; line-height: 1.4; text-decoration: none; color: var(--text-primary); }
.event-link span { display: -webkit-box; -webkit-box-orient: vertical; -webkit-line-clamp: 2; overflow: hidden; word-break: normal; overflow-wrap: anywhere; }
.event-link .event-summary { display: block; }
.event-summary em { margin-right: 4px; font-size: 11px; font-style: normal; color: var(--text-secondary); }
.event-link:hover span { color: var(--primary, #25513b); text-decoration: underline; }
.event-link small, .event-empty small { display:block; color: var(--text-secondary); margin-top: 2px; font-size: 11px; }
.event-empty { color: var(--text-secondary); }
@media (max-width: 620px) {
  .event-link, .event-empty { font-size: 12px; }
  .event-link span { -webkit-line-clamp: 3; }
  .compact-table :deep(.cell) { padding: 0 4px; }
}
.catalyst-text {
  font-size: 12px;
  color: var(--text-secondary);
}
@media (max-width: 1240px) {
  .compare-grid { grid-template-columns: 1fr; }
}
@media (max-width: 760px) {
  .heatmap-view { max-width: 100%; }
  .panel-card { padding: 8px; }
  button.stock-cell { text-align: left; }
  .toolbar { gap: 8px; }
  .tab-btn, .days-btn { padding: 5px 8px; }
  .days-group { max-width: 100%; overflow-x: auto; }
}
</style>
