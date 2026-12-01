# 量化市场状态页 v2（2026-12-01）

入口仍为 `/macro`，其他股票/加密Trend、TG模板和排名算法不变。

默认视图：四组客观市场概况 → 最新完整日线的新增变化 → 九行市场总览。无新增变化时显示持续状态，不空白。压力、修复、突破分别着色；“条件成立”不统一当作好消息。各市场点击后在抽屉查看状态与指标、历史变化、回测证据；版本、置信区间、基准、源响应和公式未删减。前瞻按独立事件计数，三个期限的评价仅在折叠详情展开。

`modules/quant/presentation.py` 只增加 `view.version=quant-view-2`，复用已有公式/状态，不改研究、事件或前瞻账本。输入缺失但已知必要条件为false时，仅增加当前展示解释；原始state继续保留null，不据此倒造首次触发。股票20日仍为交易日，加密为UTC日。汇总仅代表九个观察对象，不是全市场广度或综合买卖分。

## QVIX故障核验与处理

HTTPS入口握手失败。独立访问AKShare使用的公开HTTP下载 `http://1.optbbs.com/d/csv/d/k.csv` 成功，但文件尾部2026-11-19为空，两个对象的最后有效值均为11-18，不能把下载成功当成行情更新成功。公开资料入口见 https://github.com/akfamily/akshare/blob/main/akshare/index/index_option_qvix.py 。

保留HTTPS优先、增加同一发布者文档中的HTTP入口（只传公开行情，不传认证/账号信息，不关闭证书校验）；哈希保存原始响应并明确标记transport。CSV列身份与冻结文件核对，空/零/负值不作为有效日线，latest_valid_session不再取空白尾行日期。有效数据落后时feed标记stale并记录SourceNotUpdating。

没有用另一种隐波或RV冒充QVIX。默认总览使用仍可计算的自身RV，并提示期权源暂不可用；旧QVIX数值仅放历史详情。上游恢复后继续按同一对象、同一列自动恢复。恒科/SOX始终以自身RV为主要波动背景，恒科VHSI只作参考。

## 刷新

原账号认证保护的 `POST /api/quant/refresh` 返回202，后台执行采集；`GET /api/quant/refresh` 查询进度。跨用户/进程文件锁合并请求，5分钟冷却，复用采集运行锁；其他用户已发起或例行采集正在运行时不重复启动。成功、源仍停更、请求冷却、运行失败各自说明，不制造更新成功标记。网页可继续浏览，任务完成重读快照。

页面首次发现价格/计算快照过时会尝试一次后台检查。已知可选期权源停更不会导致每次打开就重复重抓。普通轮询仍只读快照；手动“刷新页面”及量化区“检查更新”可以发起受控检查。源数据日期与最后检查时间分开显示。

## 变更与运维

- 新增 `modules/quant/{presentation,refresh}.py`、`web/src/components/QuantDetails.vue`、`tests/test_quant_presentation.py`、本文档。
- 修改 `modules/quant/{sources,runtime,export}.py`、`interface/api.py`、`web/src/components/QuantSignals.vue`、`web/src/views/MacroDashboardView.vue`。
- `web/src/components/AppLayout.vue` 仅对/macro作用域修复手机端固定侧栏遮挡及内容最小宽度，桌面与其他路由布局不变，保留原导航/退出功能。
- 私有刷新状态 `data/quant/manual_refresh.json`，仍在已忽略的data/quant内。没有导出用户凭据或持仓。
- 备份 `/root/migration-20261201-quant-ui-v2/before.tar.gz`；回退恢复原代码与dist、重启Trade_db，保留量化数据库/历史事件，不删除账本。
- 验收覆盖真实QVIX停更、空尾行、列错配、部分条件解释、压力颜色语义、前瞻事件去重、刷新合并/冷却/失败、原量化与Agent回归，以及生产认证、真实后台刷新、桌面/手机、抽屉/证据/排序/键盘关闭。
