# P11 分布式验证：运行中扩缩容 + correlation 关联查询缺陷（2026-12-08）

> 对象：main@R46 工作树（P12-011 完成后）。采集环境：Darwin arm64，本机 compose 栈
> （PG 127.0.0.1:55432 / Kafka 127.0.0.1:19092，confluent-local 7.5.0）。
> 目标：补齐 issue #9 中 P11 的两块缺口——**「Processor 扩容」的真实分布式行为**与
> **容量下的关联链路正确性**。故障注入（Kafka/PG/通知/Edge 弱网）已有 drill 覆盖，未重复跑。

## 1. 运行中扩缩容（rebalance）演练：事件守恒

场景（`.dev/scale_drill.sh`，临时脚本未入库）：topic 6 分区，单一 consumer group；
t=0s 起 1 个 worker、500 EPS 持续 90s；**t=20s 再起 2 个 worker（扩容 1→3）**；
**t=40s 杀掉其中 1 个（缩容 3→2）**，全程不停流量。

| 指标 | 值 |
|---|---|
| 生产事件（Kafka log-end offsets 汇总） | 45000 |
| event_receipts（含幂等坍缩后） | 45000 |
| DLQ | 0 |
| push P95 / P99 | 24.1ms / 91.7ms |
| 排空（恢复后的积压排空） | 积压 16486 → 45s 内 LAG=0 |
| 稳态处理速率（排空窗口实测） | ≈ 10376 事件 / 15s ≈ **690 EPS**（本机单机上限） |

**结论**：|扩容点与缩容点各发生一次 rebalance|，前后 `kafka_offsets == receipts == 45000`，
无丢失、无重复、无死信 ⇒ at-least-once + receipts 幂等在本机分布式场景成立。
同时确认：本机 5 副本 2000 EPS×600s 长峰仍会积压（`perf-capacity-matrix-20261129` 同为
P95 数分钟量级），**容量基线必须上 perf 集群测**，本机数字只能证明"不丢不重"。

## 2. 发现并修复的缺陷：correlation 关联查询缺索引 → 高负载下静默失效

### 现象
压测期间 worker 每 30s 一条：

```
{"level":"ERROR","message":"correlation pass failed","caller":"service.go:93",
 "err":"ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"}
```

即 **吞吐越高，自动关联越不工作**（`escalation.RunOnce` 每轮先跑 `CorrelateOnce`，
失败只记日志，关联与合并被整体跳过）。

### 根因（EXPLAIN ANALYZE 实测）
`CorrelationNodes`（`internal/infrastructure/postgres/store.go:1511`）对每个 firing 实例取
「当前 incident」与「incident 是否 solo」两个子查询，而 `incident_alerts` 只有
`(incident_id, alert_instance_id)` 主键，**按 alert_instance_id 查询无索引**：

```
SubPlan 1 -> Seq Scan on incident_alerts ia ... loops=34322   (0.37ms × 34322)
SubPlan 2 -> Seq Scan on incident_alerts ia_1 ... loops=34322 (0.70ms × 34322)
Execution Time: 37247.283 ms
```

34,322 实例 / 34,322 关联行时 **37.2s**，远超默认 `ALERT_PG_STATEMENT_TIMEOUT=5s`。

### 修复
新增迁移 `0022_correlation_lookup_indexes`：

```sql
CREATE INDEX IF NOT EXISTS idx_incident_alerts_instance
    ON incident_alerts(alert_instance_id, tenant_id);
```

（tenant_id 作覆盖列：`CorrelationNodes` 的过滤条件正是这两列。）

### 修复后同库同查询
```
SubPlan 1 -> Index Scan using idx_incident_alerts_instance ... loops=34322 (0.001ms)
SubPlan 2 -> Index Scan using idx_incident_alerts_instance ... loops=34322 (0.001ms)
Execution Time: 223.384 ms
```

**37,247ms → 223ms（约 167×）**，从「必然超时」变为远低于 5s 门限。

### 回归
- `migrations/0022_*`（up/down 幂等）；`go run ./cmd/alert-migrate` 两次均为 `schema version 22`。
- `migrate_test.go`：版本断言 21→22，并新增`pg_indexes`断言——索引被误删即测试失败。
- `golangci-lint` 0 issues；`go vet` / 测试包编译通过。

## 3. 复现命令

```bash
make dev-deps                                   # PG 55432 + Kafka 19092
bash .dev/scale_drill.sh                        # 扩缩容演练（本地临时脚本）
# 缺陷复现（在有 3 万级实例的库上）：
docker exec dev-postgres-1 psql -U postgres -d <db> -qc "SET statement_timeout=0" \
  -c "EXPLAIN ANALYZE <CorrelationNodes 的 SQL>"
```

## 4. 未覆盖（需 perf 集群/外部环境）

- 1/2/3/5/8 副本 × 生产分区数的正式容量曲线（本机仅证明正确性不证明容量）。
- 2000 EPS × 600s 满足 3s SLO 的持续处理能力。
- 四集群全链路（MC-001 外部输入）与真实 DeepFlow/HUATUO/飞书钉钉沙箱。
