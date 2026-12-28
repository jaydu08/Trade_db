<script lang="ts">
interface RotationRow {
  name: string
  state: string
  count: number
  coverage_pct: number | null
  previous_up_pct: number | null
  up_pct: number | null
  breadth_change_pp: number | null
  median_pct: number | null
  previous_median_pct: number | null
  excess_pp: number | null
  previous_excess_pp: number | null
  excess_change_pp: number | null
  amount_share_pct?: number | null
  amount_share_change_pp?: number | null
  amount_count?: number
  gainers?: {symbol:string;name:string|null;change:number}[]
  high_members?: {symbol: string; name: string | null}[]
  high_count?: number
  high_breakouts?: number | null
}
export interface SectorRotation {
  window_days: number
  detail?: SectorRotation
  session_date: string
  baseline_date: string | null
  previous_baseline_date: string | null
  valid: number
  classified: number
  matched: number
  matched_pct: number | null
  groups: RotationRow[]
}
</script>

<script setup lang="ts">
import { computed, ref } from 'vue'
import HighMembers from './HighMembers.vue'

const props = defineProps<{ rotation?: SectorRotation; market: string; loading: boolean; failure: string }>()
const columns = [
  { key: 'breadth_change_pp', title: '上涨占比变化' },
  { key: 'median_pct', title: '中位涨幅' },
  { key: 'excess_pp', title: '相对同池' },
  { key: 'excess_change_pp', title: '超额变化' },
  { key: 'amount_share_change_pp', title: '成交占比变化' },
  { key: 'high_breakouts', title: '日新高' },
  { key: 'count', title: '可比股数' },
] as const
type SortKey = typeof columns[number]['key']
const sortKey = ref<SortKey>()
const descending = ref(true)
const expanded = ref(false)
const detailed = ref(false)
const hasDetail = computed(() => props.rotation?.detail?.groups.some(g => g.state !== '样本不足'))
const current = computed(() => detailed.value && hasDetail.value ? props.rotation?.detail : props.rotation)
const days = computed(() => props.rotation?.window_days ?? 7)
const groups = computed(() => current.value?.groups || [])
const excluded = computed(() => groups.value.filter(g => g.state === '样本不足'))
const comparable = computed(() => {
  const rows = groups.value.filter(g => g.state !== '样本不足')
  const key = sortKey.value
  if (!key) return rows
  return rows.sort((a, b) => {
    const left = a[key], right = b[key]
    if (left == null) return right == null ? 0 : 1
    if (right == null) return -1
    return (descending.value ? right - left : left - right)
  })
})
const visible = computed(() => expanded.value ? comparable.value : comparable.value.slice(0, 10))
function toggleOrder(key: SortKey) {
  if (sortKey.value === key && !descending.value) sortKey.value = undefined
  else {
    descending.value = key !== sortKey.value || !descending.value
    sortKey.value = key
  }
}
function format(n: number | null | undefined, suffix = '%', signed = true) {
  if (n == null || !Number.isFinite(n)) return '—'
  return (signed && n > 0 ? '+' : '') + n.toFixed(suffix === 'pp' ? 1 : signed ? 2 : 1) + suffix
}
function tone(n: number | null) {
  return !n ? '' : n > 0 ? 'pct-up' : 'pct-down'
}
function direction(state: string) {
  if (['新共振','强化'].includes(state)) return 'rising'
  if (state === '退潮') return 'falling'
  return ''
}
</script>

<template>
  <section class="rotation" :aria-busy="loading">
    <div class="scope">
      <b>{{ market }} · 行业轮动</b>
      <span v-if="rotation?.previous_baseline_date">{{ rotation.previous_baseline_date }} → {{ rotation.baseline_date }} → {{ rotation.session_date }}</span>
      <span v-if="current?.matched != null">两期可比 {{ current.matched }} 只 · {{ comparable.length }} 个行业</span>
      <button v-if="hasDetail" class="detail-toggle" :aria-pressed="detailed" @click="detailed=!detailed;expanded=false">
        {{ detailed ? '返回行业' : '细分板块' }}
      </button>
      <span v-if="failure">{{ failure }}</span>
    </div>
    <p v-if="detailed && hasDetail" class="hint">{{ market.includes('A') || market==='CN' ? '按本地细分行业归类' : '按行业和公司简介关键词分组，属于业务线索' }}，仅统计可归类标的。</p>
    <p v-if="comparable.some(g=>g.state==='仅观察')" class="hint">「仅观察」行业两期可比覆盖不足 60%，仅展示可比样本，不判断共振或退潮。</p>
    <details class="rules" v-if="rotation">
      <summary>如何看轮动？</summary>
      <p>比较相邻两段收盘收益，按当前行业分类，只用两期都有数据的同一批标的。上涨占比看有多少股票跟涨，相对同池看行业中位涨幅比同池中位涨幅高出多少。变化值按本期减前期计算，pp 表示百分点。</p>
      <p>过半上涨且行业中位涨幅为正并跑赢同池，视为共振。从无到有为新共振，失去共振为退潮。连续共振中，上涨占比和超额涨幅同步改善为强化，任一回落为分化。</p>
      <p>成交占比按两期末日都有成交额且行业已知的可比股计算，变化仅比较两个收盘日。周期按自然日回溯，休市向前取交易日。新高统计本期收盘严格高于从基准日至前一交易日所有收盘价的只数，分母为完整样本数。缺少足够数据时留空。</p>
      <p>本期有效样本 {{ current?.valid }} 只，其中 {{ current?.classified }} 只有行业分类。悬停或点按上涨占比和新高数字可看名单。每个行业至少 5 只可比且覆盖率达到 60% 才判定状态。结果只代表趋势候选池。</p>
      <p v-if="excluded.length">样本不足的行业包括{{ excluded.map(g => g.name).join('、') }}。</p>
    </details>
    <p v-if="!visible.length" class="empty" role="status">{{ loading ? '正在读取行情…' : failure || (rotation ? '当前没有满足两期可比条件的行业' : '本期暂无行业轮动数据') }}</p>
    <template v-else>
      <table aria-label="可比行业的前后两期变化">
        <thead>
          <tr>
            <th scope="col">行业</th>
            <th scope="col">上涨占比<small>前期 → 本期</small></th>
            <th v-for="col in columns" :key="col.key" scope="col" :class="col.key"
                :aria-sort="sortKey !== col.key ? 'none' : descending ? 'descending' : 'ascending'">
              <button @click="toggleOrder(col.key)">{{ col.key==='high_breakouts' ? days+' 日新高' : col.title }}<span aria-hidden="true">{{ sortKey !== col.key ? '↕' : descending ? '↓' : '↑' }}</span></button>
            </th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="g in visible" :key="g.name">
            <th scope="row"><b>{{ g.name }}</b><span class="state" :class="direction(g.state)">{{ g.state }}</span><small class="mini">{{ g.count }} 只</small><small class="mini" v-if="g.high_breakouts != null"><HighMembers :days="days" :group="g" compact /></small></th>
            <td>
              <HighMembers :days="days" :group="g" rising><span class="breadth"><span>{{ format(g.previous_up_pct,'%',false) }} →</span> {{ format(g.up_pct,'%',false) }}</span></HighMembers>
              <span v-if="g.up_pct != null" class="bar"><i :style="{width:g.up_pct+'%'}"></i></span>
              <small class="mini">变化 {{ format(g.breadth_change_pp,'pp') }}</small>
              <small class="mini" v-if="g.amount_share_change_pp != null">成交 {{ format(g.amount_share_change_pp,'pp') }}</small>
            </td>
            <td class="breadth_change_pp" :class="tone(g.breadth_change_pp)">{{ format(g.breadth_change_pp,'pp') }}</td>
            <td class="median_pct"><b :class="tone(g.median_pct)">{{ format(g.median_pct) }}</b><small>前期 {{ format(g.previous_median_pct) }}</small><small class="mini">超额 {{ format(g.excess_pp,'pp') }}</small><small class="mini">变化 {{ format(g.excess_change_pp,'pp') }}</small></td>
            <td class="excess_pp">{{ format(g.excess_pp,'pp') }}<small>前期 {{ format(g.previous_excess_pp,'pp') }}</small></td>
            <td class="excess_change_pp" :class="tone(g.excess_change_pp)">{{ format(g.excess_change_pp,'pp') }}</td>
            <td class="amount_share_change_pp" :title="g.amount_count != null ? '成交额可比 ' + g.amount_count + ' 只' : ''">
              {{ format(g.amount_share_change_pp,'pp') }}<small v-if="g.amount_share_pct != null">本期 {{ format(g.amount_share_pct,'%',false) }}</small>
            </td>
            <td class="high_breakouts"><HighMembers :days="days" :group="g" /></td>
            <td class="count">{{ g.count }}<small>覆盖 {{ format(g.coverage_pct,'%',false) }}</small></td>
          </tr>
        </tbody>
      </table>
      <button class="expand" v-if="comparable.length > 10" :aria-expanded="expanded" @click="expanded=!expanded">
        {{ expanded ? '收起' : '查看全部 ' + comparable.length + ' 个行业' }}
      </button>
    </template>
  </section>
</template>

<style scoped>
.rotation{color:var(--text);font-size:13px}
.scope{display:flex;align-items:baseline;gap:6px 14px;flex-wrap:wrap;color:var(--text-secondary);font-size:12px}
.detail-toggle{font:inherit;color:var(--accent);cursor:pointer;border:1px solid var(--border);border-radius:5px;padding:4px 9px;background:var(--surface)}
.hint{font-size:12px;color:var(--text-secondary);margin:6px 0}
.scope b{font-size:14px;color:var(--text)}
.rules{margin:8px 0;line-height:1.65;color:var(--text-secondary)}
.rules summary{cursor:pointer}
.empty{text-align:center;margin:32px 0;color:var(--text-secondary)}
table{width:100%;border:1px solid var(--border);border-spacing:0;border-radius:9px;background:var(--surface);overflow:hidden}
td,th{padding:10px;text-align:right;border-bottom:1px solid #ebefeb;font-weight:400;white-space:nowrap}
th:first-child,th:nth-child(2),td:nth-child(2){text-align:left}
th:first-child{white-space:normal;overflow-wrap:anywhere}
th:nth-child(2),td:nth-child(2){width:144px}
thead th{background:#f2f5f1;color:var(--text-secondary);font-weight:550}
th button{font-size:inherit;color:inherit;font-weight:inherit}
th button span{font-weight:400;margin-left:3px}
tbody tr:last-child > *{border:0}
tbody tr:hover{background:var(--bg-hover)}
small,.breadth span{color:var(--text-secondary);font-size:12px}
small{display:block}
.state{display:inline-block;font-size:12px;background:var(--bg-hover);color:var(--text-secondary);border-radius:4px;padding:1px 5px;margin-left:7px}
.state.rising{background:#fbebea;color:var(--red)}
.state.falling{background:#e2f3eb;color:var(--green)}
.bar{display:block;max-width:112px;height:4px;margin-top:5px;border-radius:3px;background:#e1e8e3}
.bar i{display:block;height:100%;background:#40836a;border-radius:3px}
.expand{display:block;margin:14px auto;color:var(--accent)}
.mini{display:none}
@media(max-width:1150px){
  td,th{padding:8px 6px}
  .state{display:table;margin:3px 0 0}
  th:nth-child(2),td:nth-child(2){width:114px}
}
@media(max-width:1140px){
  .breadth_change_pp,.excess_pp,.count,.excess_change_pp,.amount_share_change_pp,.high_breakouts{display:none}
  .mini{display:block}
  .bar{margin-bottom:5px}
}
@media(max-width:460px){
  td,th{font-size:12px}
  small,.breadth span{font-size:11px}
  th:nth-child(2),td:nth-child(2){width:105px}
}
</style>
