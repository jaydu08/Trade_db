# 120 与 250 交易日复权走势

慢趋势榜在选股完成后补充长期价格背景。每个窗口使用本地市场相邻的 N+1 个收盘价计算 N 段收益。它们不改变打分、排序、市场分组和交易日，也不替代前瞻评价的原始收盘价。

## 价格与交易日

- A 股采用腾讯明确标为 `qfqday` 的前复权日线，要求返回的股票代码对应请求、最新复权收盘对应同日原始收盘。请求里带有 `qfq` 但只返回 `day` 时拒绝使用。[腾讯日线示例](https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh601100,day,,,285,qfq)
- 港股、美股采用腾讯 `day` 原始日线和新浪逐只证券的前复权因子。最近 60 个交易日的可比原价须与冻结候选数据一致。美股必须从腾讯报价核实交易场所后缀，保留类别股。价格核对允许相对偏差 0.01% 或绝对偏差 0.0011，两者取宽。
- 新浪因子按生效日期选取当日或此前最近一条。港股计算原始收盘乘以 `f`，美股在乘积上加 `c`。代码不符、未来生效、因子日期重复、记录数量不符或最新因子不为 1 和 0 时均拒绝。历史因子未覆盖到的日期不假设为 1。计算方式参照 AKShare 的 [港股行情](https://github.com/akfamily/akshare/blob/main/akshare/stock/quote/stock_hk_sina.py) 和 [美股行情](https://github.com/akfamily/akshare/blob/main/akshare/stock/quote/stock_us_sina.py)。示例可查 [腾讯控股前复权因子](https://finance.sina.com.cn/stock/hkstock/00700/qfq.js) 和 [苹果前复权因子](https://finance.sina.com.cn/us_stock/company/reinstatement/AAPL_qfq.js)。
- 按本地收盘交易日对齐，休市不计入，半日市计一天。沿用系统年度日历，首批 250 交易日窗口额外核过 2025 年 12 月的 [上交所安排](https://www.sse.com.cn/disclosure/dealinstruc/closed/c/c_20241223_10767110.shtml)、[港交所安排](https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2024/ce_SEHK_CT_063_2024.pdf) 和 [纽约交易所日历](https://www.nyse.com/publicdocs/ICE_NYSE_2025_Yearly_Trading_Calendar.pdf)。无核实日历时该窗口留空。
- 上述行情为供应商前复权口径，不能据此推算投资者实际含税、股息再投资或汇率收益。价格核对检验了挂牌身份、日期和近端价格的一致性，未独立审计所有公司行动。复权因子仍可能滞后或修订。跨市场研究应核对各市场的起止日和来源。

## 字段

| 键 | 解释 |
|---|---|
| `session_date`、`start_120s`、`start_250s` | 完成的交易日和每个有效窗口的起点 |
| `return_120s_pct`、`return_250s_pct` | 复权收盘之比减一，以百分比表示，示例 5 表示上涨 5% |
| `high_gap_250s_pct` | 最新复权收盘相对最近 250 根复权收盘最高值的涨跌百分比，含最新一天 |
| `risk_flags` | 较 250 日高点回落至少 25% 或疑似复权跳变，仅用于研究核对 |
| `quality` | 两个窗口完整为 `ok`，仅 120 日完整为 `partial`，两者都无可用收益为 `missing` |
| `source`、`checked_at` | 使用或尝试核对的来源及检查时间，带 UTC 偏移 |
| `missing_reason` | `not_collected` 表示尚未取得当日证据，`incomplete_250s` 等表示缺日或零成交，`abnormal_jump_120s` 等表示相邻复权价比不在 0.55 与 1.80 之间。还有来源、身份、报价冲突和时间检查的失败原因 |

## 调度与复核

`modules.monitor.long_context.refresh` 仅供后台定时任务调用，按传入优先次序串行查询，函数默认每市场每轮最多 32 只、25 秒。第七版定时更新传入每市场最多 64 只、55 秒。每次请求单独限时，超过预算不再发起后续请求。收到限流或拒绝访问响应即终止本轮，另有三次请求失败停止条件。可在首次冻结前分批补充。当天已冻结的结果不因缓存补全而改变。

独立缓存位于 `data/market_evidence/adjusted/{market}.{session_date}.v1.json.gz`。只有最新已完成的市场交易日可采集。已有同日数据不重写，文件通过临时文件原子替换。只读 `context` 核验交易日、来源、最近收盘与采集时间。历史回放传入原始带时区的 `cutoff`，或直接读旧版冻结结果。网页和 Agent 不请求外部行情。归档仅保留汇总字段。

离线回归命令为 `python3 -m unittest discover -s tests -p test_long_context.py`。
