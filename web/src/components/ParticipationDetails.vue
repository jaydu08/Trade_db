<script setup lang="ts">
defineProps<{ context?: any }>()
function n(v: any) { return v == null ? '—' : Number(v).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) }
function pct(v: any) { return v == null ? '—' : `${n(v * 100)}%` }
function fundingPct(v: any) { return v == null ? '—' : `${Number(v * 100).toLocaleString('zh-CN', { maximumFractionDigits: 4 })}%` }
</script>

<template>
  <section v-if="context" class="participation-details">
    <h4>参与与资金背景 <small>{{ context.session_date }}</small></h4>
    <p v-if="context.relative_strength?.quality === 'ok'">20日较{{ context.relative_strength.benchmark }}：<b>{{ context.relative_strength.value > 0 ? '+' : '' }}{{ n(context.relative_strength.value) }}%</b> <small>同日期价格比率收益</small></p>
    <template v-if="context.market_breadth">
      <p v-if="context.market_breadth.advancing_share != null">行情覆盖池上涨占比 <b>{{ pct(context.market_breadth.advancing_share) }}</b> · 上涨 {{ n(context.market_breadth.advancing) }} / 下跌 {{ n(context.market_breadth.declining) }} / 平盘 {{ n(context.market_breadth.unchanged) }}</p>
      <p v-else>同交易日广度暂缺。</p>
      <p v-if="context.turnover?.ratio != null">覆盖池成交额 <b>{{ n(context.turnover.value) }} {{ context.turnover.unit }}</b> · 较此前可比成交额中位数 <b>{{ n(context.turnover.ratio) }}倍</b> <small>{{ context.turnover.history_count }}个历史观测</small></p>
      <p v-if="context.equal_weight_proxy?.quality === 'ok'">RSP/SPY等权相对表现：<b>{{ context.equal_weight_proxy.value > 0 ? '+' : '' }}{{ n(context.equal_weight_proxy.value) }}%</b> <small>20个交易日、复权ETF代理</small></p>
      <small>广度覆盖{{ n(context.market_breadth.observed_total) }}只同日有效证券；可能包含基金等产品，非指数成分股或交易所全市场总数。美国指数成交量不换算为美元成交额。</small>
    </template>
    <template v-if="context.crypto">
      <p>永续持仓量24h变化 <b>{{ pct(context.crypto.oi_change_24h) }}</b> · 数量 {{ n(context.crypto.oi_quantity_end) }} {{ context.crypto.oi_quantity_unit }}</p>
      <p>持仓名义金额 {{ n(context.crypto.oi_notional_end) }} USDT <small>单独列出，不作为持仓数量增长</small></p>
      <p>UTC日已结算费率合计 <b>{{ fundingPct(context.crypto.funding_24h) }}</b> <small>{{ context.crypto.funding_count ?? '—' }}次结算；非下一期预测费率</small></p>
      <p>现货日成交额 {{ n(context.crypto.spot_quote_volume) }} USDT · 较此前20个完整UTC日中位数 <b>{{ n(context.crypto.spot_volume_ratio) }}倍</b></p>
      <small>仅币安USDT现货与USDⓈ-M永续。持仓增加不区分多空；费率是拥挤背景，不是买卖指令。</small>
      <p v-if="context.crypto.missing_reasons?.length" class="missing">部分输入暂缺：{{ context.crypto.missing_reasons.join('；') }}</p>
    </template>
    <details><summary>口径、覆盖范围与来源</summary><p v-for="note in context.limitations" :key="note">{{ note }}</p><pre>{{ JSON.stringify(context, null, 2) }}</pre></details>
  </section>
</template>

<style scoped>
.participation-details{margin:18px 0;padding:16px;background:#f1f5ed;border-radius:8px;font-size:12px;line-height:1.8;color:#51684a}.participation-details h4{font-size:14px;margin:0 0 10px;color:#304b34}.participation-details h4 small{font-weight:400;margin-left:8px}.participation-details p{margin:7px 0}.participation-details small{font-size:11px;color:#849079}.participation-details b{font-weight:500}.participation-details details{margin-top:10px;color:#87937d;font-size:11px}.participation-details summary{cursor:pointer}.participation-details pre{max-height:260px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;font-size:10px}.missing{color:#9b7c4c}
</style>
