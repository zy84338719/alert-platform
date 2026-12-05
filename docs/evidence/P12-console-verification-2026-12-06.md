# P12 治理与质量控制台验证（2026-12-06）

控制台四页（P12-011）在真实栈上走通「模拟 → 灰度 → 回滚 → 版本审计 → 质量趋势」全流程，
截图见同目录 `p12-console-*.png`。

## 环境

- 专用数据库 `alert_console_*`（迁移至 0020，schema 20），resident PG 55432 / Kafka 19092。
- `alert-api`（含内嵌控制台，:18881）+ `alert-worker`（消费/应用事件）。
- 种子：来源 + 凭证、平台令牌（platform_admin）、双渠道、双路由（老 priority 10 / 新
  priority 5，同 matcher）、一次 enable/disable（制造两条修订）。

## 操作与证据

1. **模拟（P12-005）**：`#/simulate` 点击「回放」，窗口内 3 条事件全部求值，命中 v2 路由，
   接收人 `default`（默认渠道回退），零副作用 —— `p12-console-simulate.png`。
2. **灰度（P12-007）**：`#/rollouts` 表单保存新路由的 `partial / 集群 c1 / 100%` 门（v1），
   列表显示门；「预览」显示匹配 3 条、准入 3 条 —— `p12-console-rollout.png`。
3. **回滚（P12-007）**：点「回滚」→ stage 改回 `shadow`（v2），列表即时反映 ——
   `p12-console-rollback.png`（既有通知链路由旧路由兜底，灰度/回滚期间不受干扰）。
4. **策略版本（P12-004）**：`#/governance` 查询老路由，v3 enable / v2 disable / v1 create，
   diff 字段级可读 —— `p12-console-governance.png`。
5. **质量（P12-008/009）**：`#/quality` 展示降噪对比（3 触发 / 3 incident / 0% 降噪，当日无
   关联合并）与日滚存（2026-12-05：3 触发、3 incident、无人确认 100%、通知 3）——
   `p12-console-quality.png`。

## 顺带修复（证据过程中发现）

来源未携带 `occurred_at` 时 `event_history.occurred_at` 为 NULL，事件历史与模拟查询会
整体漏掉该事件。已让 `ListEvents` 的时间过滤/排序/返回回退到 `received_at`，并新增
`TestListEventsFallsBackToReceivedAt` 回归。控制台对 proto 零值（`omitempty` 省略）做了
`?? 0` 兜底（灰度 percent=0、质量表 0 值不再显示 undefined）。

## 复现要点

- 用浏览器打开 `http://<api>/console`，右上角粘贴平台令牌；
- 模拟页默认最近 1h；灰度页路由 ID 取自「路由」页；质量页「重算昨日」按 UTC 日界计算。