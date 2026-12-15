# Agent名单时间与港股指数单位修复（2026-12-15）

## 关注名单

此前`write_focus`只比较除generated_at外的内容，无变化时直接返回旧文件，导致11月19日的生成时间长时间不变。现在`export_date`驱动逐日刷新，`generated_at/exported_at`记录实际本地导出时间；同日内容相同则保留第一次导出，避免重复提交。未新增定时服务，沿用原日/周/月发布任务。

`membership_hash`只计算排序后的market/symbol；`membership_last_changed_at`表示首次导出观察到成员变化的时刻，不声称是UI实际修改时刻。历史未记录的最后修改时间保留null，`membership_tracking_started_at`记录新机制起点。资料变化不改变成员时间；源不完整时不覆盖已确认的成员跟踪状态。私有状态`data/agent_focus_export_state.json`仅存hash与时刻，不存账户、持仓来源、价格或仓位。

`profile_asof`保留数据库真实更新时间。`profile_stale`保持兼容，明确是超过180天的复核提示；新增`profile_review_due/status/age_days`与独立`profile_policy`，不能将名单每日导出当作公司简介更新，也不能因静态简介较旧认定名单失效。本次没有虚构更新公司资料。

## 港股指数

已实际核对腾讯`qt.gtimg.cn`的HSI、HSCEI、HSTECH与00700响应。三个指数原生field 6、36、37数值相近或仅精度不同，而普通腾讯股票的field 6、37分别是股数和金额、数值显著不同。没有可验证的指数字段单位/成分汇总定义，不能直接套普通股票解析或乘一个倍率猜金额。

解析层对这三个港股指数以及供应商标注ZS的港股指数将volume/amount置null，保留`provider_raw_metrics`，明确unverified。股票及CN/US原解析不变。Agent的`qualify_index_record`也会重新限定旧缓存：指数volume、turnover、单位/币种置null，分别标注质量与原因。价格、涨跌幅、报价时间仍独立有效；不影响真实HK行情覆盖池的总成交额。

健康报告列出未核验指数指标，整体可为partial，不把价格标成过期，也不阻断其他可用数据。

## 历史留痕与验证

`repair_agent_hk_index_metrics.repair`仅修正指定日的HK指数量额及质量元数据。原快照、原health分别保存在`agent/v1/revisions/<date>/`，记录原SHA256、修订时间、原路径和prices_modified=false。保留generated_at和archive_date，仅snapshot_id增加修订后缀；matching latest随修订同步。严格断言所有指数价格、涨跌、时间及非HK指数元数据内容不变；重复执行不再修订。

本轮只对12月14日、15日已发布日档执行该修订，不批量重写旧历史、周/月报告。未来日档自动使用新限定。前端交互、TG推送、Trend筛选及股票/加密行情计算均未修改，无需重启现有后台。

83项相关测试通过（名单10、市场上下文9、报价回退22、修订3、日档5、周/月34）。真实数据预演确认4只成员不变、公司资料仍为4月真实日期；HSI/HSCEI/HSTECH量额置空、价格保留，00700股票解析不变。指定历史修订第二次执行为空，支持幂等重试。
