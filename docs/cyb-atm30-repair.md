# 创业板ETF独立ATM隐波恢复（2026-12-01）

## 数据与口径

新指标 `cyb-etf-atm30-close-1.0.0`，名称“创业板ETF ATM隐波30日（自算）”。标的是深交所159915易方达创业板ETF，价格走势仍是399006创业板指，ETF/指数有跟踪差异。

深交所期权子网 `https://www.sse.org.cn/option/quotation/contract/daycontract/index.html` 提供合约目录；历史风险表仅用于核对当日合约身份，不将希腊字母当隐波。通过 `ShowReport` 的 `option_hyfxzb` 和 `txtSearchDate` 按日查询，标准合约代码 `159915[CP]YYMMMxxxxxx` 中行权价整数除1000，排除调整合约。当前/未来到期日来自官方每日合约目录；过去到期日按第四个周三、遇休市后延至ETF实际交易日计算。

新浪 `StockOptionDaylineService.getSymbolInfo?symbol=CON_OP_900xxxxx` 取精确日期的期权收盘，ETF用新浪159915日线；不替换成指数价格。合约目录、ETF、期权响应均保存原文SHA256和采集时间，JSONP仅解析JSON，不执行。请求使用数据站点正常Referer；不使用代理、私钥、付费接口。

每个期限选离ETF收盘最近的标准同执行价认购/认沽；零利率折现近似下，以 `F=K+C-P` 推算远期，反解Black远期认购价格。优先选择包围30自然日的两到期，以总方差插值；到期当天合约排除，最短1天，上限190天（包括季月）。换月后若最短期限为31–35天，明确采用该期限IV近似30天，`tenor_method=nearest_31_35d_flat_iv_approximation`，不冒称真正插值；最短期限超过35天不外推。缺精确日期、价格非正、违反价格边界、远期与ETF偏离超过5%、IV不在1%–300%时留缺失原因，不挑换其他行权价以美化结果。上述期限政策在独立新版本中固定，不按收益结果选择。

这是收盘价的单执行价ATM近似，不是全执行价QVIX/VIX，也不是可执行报价。没有可靠的历史买卖价差/成交量验证，不将新浪原始volume作为流动性证据；临到期收盘不同步、低交易和价格离散可能影响观测。

## 历史与状态

新序列单独存 `series(CYB,iv_atm30)`、feed `iv_atm30:CYB`，不修改 `series(CYB,iv)`、旧66条规则、冻结研究、旧事件/前瞻台账。原IV90_DOWN在UI归入旧QVIX研究，不作为新隐波的当前信号。

历史百分位/90分位取指数此前252个完成交易日、排除当日，至少240个有效新口径观测且跨度至少350自然日。缺失不前填；不足时高隐波状态、分位均null。新组合仅描述“新隐波≥自身90分位且指数20日收益<0”，独立state，不生成旧规则事件，不借用胜率。新收益回测尚未完成。

## 调度与回滚

网页/API只读缓存；现有30分钟quant任务中按小时检查最新3个ETF交易日。每个HTTP请求15秒、最多2次尝试，缓存1小时；不阻塞请求处理。历史回补用独立脚本和同一run.lock，断点续跑，已成功日期跳过：

```
OPENBLAS_NUM_THREADS=1 python3 scripts/backfill_cyb_iv.py --root /root/Trade_db --start 2025-11-01
python3 scripts/run_quant_monitor.py --root /root/Trade_db --offline
```

首次回补建议在隔离root执行，并通过systemd MemoryMax/CPUQuota限制资源；验证后仅将新序列、feed与raw/cache合入生产。不得覆盖生产SQLite及现有事件。

日/周/月Agent快照均含 `quant.markets[].iv_atm30`，包括精确日期、value、模型版本、覆盖窗口、期限输入、来源/质量与限制；完整quant导出保留该结构。`iv_quality`仍描述原QVIX，`current_iv_quality`描述新口径，`legacy_iv_note`明确区分。原已发布报告保持冻结，用新preview验证链路。

回滚恢复本次代码/前端发布备份；新kind是增量数据，无需删除。新源失效时页面退回自身RV，不用旧QVIX冒充当前隐波。本次不修改TG格式、推送筛选或原Trend算法。

## 上线验收

2025-11-03至2026-11-30共262个ETF交易日逐日通过，11日标为31–35日期限近似，其余为30日方差插值（含精确30日期限）。所有期限反解和聚合值均离线复算一致；此前252个指数交易日窗口实际覆盖252/252。11月30日44.61589256%，自身百分位94.4444%，90分位42.76145276%，指数20日收益+3.39546%，独立高隐波下跌组合为false。

7项新增测试、64项既有quant测试通过，TypeScript/Vite构建通过；生产认证API、桌面/390px手机回放通过，保留9个对象、原66条规则、旧QVIX研究与事件。日/周/月完整导出通过，公开预览经origin/agent-data回读验证。本轮没有为新口径增加收益回测或实时事件胜率。
