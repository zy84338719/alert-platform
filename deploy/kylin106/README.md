# Kylin Insights（106）告警写回

平台侧把 106 的 Kylin Insights 当外部源接入时，卡在「策略存在、事件为零」。
本目录是补齐评估环节的实现：**自己算，再写回产品的 `event.alert_event`**，让原生界面直接显示告警。

> 实现是仓库里的 `cmd/alert-bridge` + `internal/application/upstreambridge`。
> 最早的原型是 106 上的一个 python 脚本，已下线并移除（见文末），现在只跑 Go 版。

## 基线

| 项 | 值 |
|---|---|
| 源码仓库 | `https://om-gitlab.kylinos.cn/obs/kylin-insights-server`（内网，需账号） |
| 分支 / 提交 | **`main_v5` @ `b5ba112`** |
| 线上镜像 | `kylin-insights-server:main_v5-20261210-b5ba112f-gitlabci-amd64`（与上表一致） |
| 命名空间 | `kylin-insights`（106 = `10.44.56.106`，Kylin V10） |

访问方式：本机解析不了 `om-gitlab.kylinos.cn`，但 106 可以（`10.44.13.22`），所以克隆、打包都在 106 上做。

## 为什么需要自己写

`main_v5` 里与告警相关的代码只有三块，没有评估器：

| 位置 | 作用 | 有没有评估 |
|---|---|---|
| `server/controller/db/mysql/migration/rawsql/init.sql`（25 条）+ `default_init.sql`（15 条） | `INSERT INTO alarm_policy` 出厂种子，共 **40 条** | — |
| `server/controller/tagrecorder/ch_alarm_policy.go` | 把策略 `id/name/user_id` 每分钟同步进 CH 的 `flow_tag.alarm_policy_map` | 纯同步 |
| `server/ingester/event/dbwriter/alert_event_writer.go` + `decoder/decoder.go:429` | **消费者**：解 gRPC 的 `alert_event.AlertEvent` 落 `event.alert_event` | 只是写入端 |
| `server/querier/.../metrics/alarm_event.go` | 查询口径，`GetAlarmEventMetrics()` 返回空 map（注释 `// TODO`） | — |

`threshold_critical / threshold_error / threshold_warning` 只出现在 `.sql` 里，**没有一行 Go 读它**；
`server/controller/http` 没有告警路由。所以「谁按阈值算出事件」这一段，产品里没有。

## 设计

策略驱动，不写死检查项。

1. 读 `insights.alarm_policy`（`deleted=0 and state=1`）的 `query_params`：
   ```
   {"DATABASE":"kylin_insights_tenant","TABLE":"kylin_insights_agent_monitor","interval":60,"window_size":5,
    "QUERIES":[{"SELECT":"Min(`metrics.max_millicpus_ratio`)*100 AS `cpu_usage`","WHERE":"1=1",
                "GROUP_BY":"`tag.host`"}]}
   ```
2. 翻译成 ClickHouse SQL。ext_metrics 是**数组列**存储（`tag_names/tag_values/metrics_float_names/metrics_float_values`），
   逻辑表靠 `virtual_table_name` 区分：
   - `metrics.X` / `module.metrics.X` → `metrics_float_values[indexOf(metrics_float_names,'X')]`
   - `tag.Y` → `tag_values[indexOf(tag_names,'Y')]`
   - `Min/Max/Avg/Sum/Count` 直接映射，`Last` → `argMax(expr, time)`
   - `AS` 别名叫什么不重要：别名只做净化，**指标列固定放在最后一列**（解析时 `f[-1]` 是数值、`f[:n]` 是标签）
3. 与 `threshold_critical/error/warning`（`{"OP":">=","VALUE":70}`）比对，按 critical > error > warning 定级。
4. 状态机（JSON，`/var/lib/alert-bridge/state.json`）：进入告警或级别变化写一行；**连续 2 轮正常**
   （`-recover-after`，默认 2）才写 `event_level=5`；恢复后进入 **3 轮冷却**
   （`-rearm-ticks`，默认 3），冷却期内即使又超限也不写新事件，避免抖动量产。
5. 写 `event.alert_event`（Distributed → `alert_event_local`），`_id` 按 `alert_event_writer.go:SetId` 的规则
   `time<<32 | analyzerId<<22 | counter` 生成；`team_id/user_id` 取 1（与策略表一致）。
6. **同步 flow_tag 索引**（等价 ingester 的 `GenerateNewFlowTags`）：每个标签写一行
   `flow_tag.alert_event_custom_field`，每个 `(field, value)` 写一行 `alert_event_custom_field_value`，
   本地 SQLite 记账去重，且**先落库成功再记账**，避免 CH 抖动时永久丢标签。

`event_level` 枚举：1 致命 / 2 错误 / 3 警告 / 4 无数据 / 5 恢复 / 6 信息。

## 部署（106）

```
/opt/ki-alarm-bridge/alert-bridge     # 评估器（cmd/alert-bridge 的静态 linux/amd64 产物）
/opt/ki-alarm-bridge/run.sh           # 包装脚本（flock 防并发），日志 /var/log/alert-bridge.log
/var/lib/alert-bridge/state.json      # 状态机 + 标签去重记账
/etc/alert-bridge.env                 # 0600：DSN、CH、平台地址与来源凭据
# crontab: * * * * * /opt/ki-alarm-bridge/run.sh
```

首次部署需要在 ClickHouse 建 4 张索引表（Distributed + 各自的 `_local`），
DDL 照抄 `flow_tag.event_custom_field(_value)` 只改名，`ON CLUSTER default` 一次到位：

```
flow_tag.alert_event_custom_field        / _local          ReplicatedReplacingMergeTree
flow_tag.alert_event_custom_field_value  / _local          ReplicatedSummingMergeTree
```

历史事件补索引：Go 版没有单独的回填子命令，`-dry-run` 只做评估不落库；需要回填时直接按
`flow_tag.alert_event_custom_field(_value)` 的列手写 INSERT（python 原型里的 `--backfill-tags` 已随原型移除）。

停用：`crontab -l | grep -v alert-bridge | crontab -`

## 实测（2026-12-10）

| 项 | 结果 |
|---|---|
| 策略总数 | 40（state=1, deleted=0） |
| 可评估 | **29**（`query_params` 带完整 `QUERIES` 规格） |
| 不支持 | 11（10 条 EE 内部事件：采集器/控制器/数据节点失联、授权与 voucher、policy-event、platform-event；1 条走 `PROM_SQL`） |
| 取数 | 29 条全部成功，0 失败 |
| 真实触发 | **5 条**：`invalid_packets`（≥1，实测 2~4，两台采集器）、`采集器 WARN 日志过多`（≥1，三台采集器） |
| 幂等 | 连续三轮 `rows=0`，库内条数稳定 |
| 恢复分支 | 用临时状态行验证：写出 `event_level=5` 一行，随后清理（count 回到 5） |

## 抖动

按分钟窗口计数的策略（`采集器 WARN/ERR 日志过多`、`*_drops`）数据本身会在 0 和 2 之间跳，
即使有 2 轮恢复门槛 + 3 轮冷却，运行中仍可能看到周期性的触发/恢复对——这是数据特性，不是评估器缺陷。
要更稳，把该策略的 `window_size` 调大（窗口内累计更平滑），或在 `query_params` 里加 `delay`。

## 策略调参（2026-12-10，改的是产品库里的策略本身）

`采集器 WARN 日志过多`（`alarm_policy.id = 8`）原来按「最近 1 分钟 WARN 条数 `>= 1`」判，
实测三台采集器基线就是 **2~4 条/分钟**（5 分钟累计 6~14），阈值几乎恒真，导致每分钟都可能闪。

| 项 | 调整前 | 调整后 |
|---|---|---|
| `query_params.window_size` | 1（1 分钟） | **5**（5 分钟） |
| `threshold_warning` | `{"OP":">=","VALUE":1}` | **`{"OP":">=","VALUE":20}`** |

只放大窗口不改阈值会更糟：5 分钟累计恒大于 1，告警会变成**常亮不恢复**。所以按基线（约 2 条/分钟）
把阈值抬到 20（≈ 4 条/分钟），保留「真有尖峰才报」的语义。

- 原值备份：`106:/root/ki-alarm-policy-backup.txt`
- 回滚：

```sql
UPDATE insights.alarm_policy
SET query_params = REPLACE(query_params, '"window_size":5', '"window_size":1'),
    threshold_warning = '{"OP":">=","VALUE":1}'
WHERE id = 8;
```

`采集器 ERR 日志过多`（id = 9）**没动**：实测 error 计数全为 0，本来就不抖。

调参后策略 8 从「每分钟闪」变成「只在 5 分钟累计越过 20 时报」：17:54/17:55 各报一次
（值 22 / 20），17:59/18:00 正常恢复（值降到 12），符合预期。
调参前的 46 条历史行（23 触发 + 23 恢复，16:24~17:27）已按 `time < 17:30` 清理，
四个分片各做一次 `ALTER TABLE event.alert_event_local DELETE … SETTINGS mutations_sync=1`。

## 逐条按基线调阈值（2026-12-10）

基线是用下面这条 SQL 现算的（按 1 分钟分桶、拉 6 小时，每个 host 一个样本；python 原型里的 `--baseline` 已随原型移除）：

```sql
SELECT quantile(0.5)(v), quantile(0.95)(v), quantile(0.99)(v), max(v)
FROM (SELECT toStartOfInterval(time, toIntervalMinute(1)) b,
             tag_values[indexOf(tag_names,'host')] h,
             Min(metrics_float_values[indexOf(metrics_float_names,'max_millicpus_ratio')])*100 v
      FROM kylin_insights_tenant.kylin_insights_collector_local
      WHERE time > now()-21600 AND virtual_table_name='kylin_insights_agent_monitor'
      GROUP BY b,h)
```
结果很直白：**多条策略的阈值 `>=1` 远低于常态值**，于是每分钟都在「超限/正常」之间跳。

取新阈值的规则：`new = max(2, ceil(p99 × 2))`；当 `p99 = 0`（只有偶发尖峰）时用 `max / 2`，保证尖峰仍能触发。

| id | 策略 | 基线 p95 / p99 / max | 旧阈值 | 新阈值 |
|---|---|---|---|---|
| 9 | 采集器 ERR 日志过多 | 0 / 3 / 18 | ≥1 | **≥6** |
| 11 | 数据丢失 dispatcher.kernel_drops | 1.78M / 2.81M / 6.27M | ≥1 | **≥5,600,000** |
| 12 | 数据丢失 queue.overwritten | 0 / 0 / 4.65M | ≥1 | **≥2,300,000** |
| 13 | 数据丢失 l7_session_aggr.throttle-drop | 369K / 572K / 1.67M | ≥1 | **≥1,100,000** |
| 16 | 数据丢失 ebpf_collector.user_enqueue_lost | 316K / 1.00M / 1.37M | ≥1 | **≥2,000,000** |
| 17 | 数据丢失 dispatcher.invalid_packets | 9 / 12 / 12 | ≥1 | **≥24** |
| 19 | 数据丢失 flow_map.drop_by_window | 0 / 0 / 11,544 | ≥1 | **≥5,700** |
| 22 | 数据丢失 quadruple_generator.drop-before-window | 0 / 0 / 5,727 | ≥1 | **≥2,800** |
| 25 | 数据丢失 collect_sender.dropped | 0 / 1 / 2 | ≥1 | **≥2** |

`采集器 CPU 超限`（id=3）**没动**：6 小时里 103/104/105 三台的 p95 到 100~104%，而当前实测
`master01` 62%、其余 2~5%——那是当时真实尖峰，不是噪声。逐条核对后当前 `fired=0`，符合预期。

调整后：20:57 一轮写出 4 条恢复（把旧阈值下还在挂的 key 收尾），20:58 起 `fired=0`。

- 全部 40 条策略的原值备份：`106:/root/ki-alarm-policy-backup-full.txt`（TSV：id / query_params / tc / te / tw）
- 回滚示例：`UPDATE insights.alarm_policy SET threshold_warning = '{"OP":">=","VALUE":1}' WHERE id = 17;`
## 干净起步态（2026-12-10 21:05）

阈值按基线调好后，库里剩下的 102 条全是「旧阈值下跑出来」的历史（16:24~20:56）。已清理：

| 项 | 处理 |
|---|---|
| 事件行 | 102 条备份到 `106:/root/ki-alarm-events-backup.tsv`（TSV，22K），然后 4 个分片 `TRUNCATE TABLE event.alert_event_local` |
| `flow_tag` 索引 | **保留**（只是标签字典：2 行 field / 7 行 value），界面筛选框仍有可选值 |
| 状态机 | `firing=0`、`miss=0`；冷却表加了自动清理（`until < now - 1h`） |
| 验证 | 21:04 那轮 `fired=0 / rows=0`，事件表 0 行，之后保持 |

从现在起，只有真正越过基线阈值的指标才会产生事件。
## 推送到 alert-platform（2026-12-10 打通）

事件除了写回 Kylin 自己的 `event.alert_event`，还会按 Alertmanager webhook 格式推给我们平台，
使 43 控制台的「告警」页能看到 Kylin 的告警。

**配置**：`/etc/alert-bridge.env`（0600）里的 `BRIDGE_PLATFORM_URL` / `BRIDGE_PLATFORM_TOKEN`

```
{"url":"http://10.60.226.43:30707","token":"aps_…（来源 kylin-insights-106 的凭据）","enabled":true}
```

**推送端点**：`POST /ingest/external/alertmanager/v1/events`，头 `Authorization: Bearer <来源凭据>`。
106 → 43 单向可达（反向不通），所以推送只能由 106 发起。

**标签映射**（平台 `internal/adapter/translate/alertmanager.go` 的契约）：

| AM label | 取值 | 说明 |
|---|---|---|
| `alertname` | 策略名 | 必填，平台据此建 `alert_instances.name` |
| `cluster` | `kylin106` | 覆盖来源的 cluster fallback |
| `namespace` | `kylin-insights` | |
| `severity` | critical / error / warning（按 event_level 1/2/3） | |
| `uid` | `<policy_id>\|<target_uid>` | 实体标识，同一策略同一对象的生命周期用同一个 |
| `host` / `instance` | 采集器名 | `instance` 让平台推出 resource_type=instance |
| `source` | `kylin-insights-server` | |

**episode 语义（关键）**：`resolved` 必须带**与 firing 相同的 `startsAt`**。
平台的 observation key 是 `hash(uid, signal, alertname, startsAt)`——startsAt 不一致，恢复事件
会被当成新句子的 firing，或者被判重复丢弃。所以状态机里存了 `first_seen`，恢复时把它作为 startsAt。

**自检**：把一个策略的阈值临时降到必然触发，跑一轮 `alert-bridge`，看返回里的 `events/pushed`；
恢复阈值后再跑两轮看 `recovered`。每轮输出里 `pushed` 和 `flow_tags` 分别是推送与索引写入条数。

### 验证记录

| 项 | 结果 |
|---|---|
| 来源健康 | `kylin-insights-106` 从 `stale` 变 `ok`，`last_seen` 每小时刷新 |
| 自检推送 | firing 1 / resolved 1 → 平台建实例并落 `resolved` |
| 真实路径 | 临时把 `collect_sender.dropped` 阈值降到必然触发，跑一轮：CH 写 6 行、平台建 **6 个 firing 实例**；阈值复原后两轮正常 → 6 个实例自动转 `resolved` |
| 清理 | 测试实例已按外键顺序删除（`notification_attempts` → `notification_outbox` → `incident_alerts` → `alert_transitions` → `alert_instances`），平台侧 `kylin106` 归零 |

### 还没做

43 的 DeepFlow 策略结构与 Kylin 同构（`query_params.QUERIES`，库名 `deepflow_tenant`），
同一套评估逻辑可以复用；但 43 节点没有 python 运行时，落地要么把评估器改写成 Go 子命令塞进
`alert-platform` 镜像跑 CronJob，要么给 43 单独做一个带 python 的小镜像。这一步还没动。
## Go 桥（cmd/alert-bridge，2026-12-10）

评估器已改写成仓库内的 Go 子命令，不再依赖 106 上的 python 脚本：

| 路径 | 作用 |
|---|---|
| `cmd/alert-bridge` | 一次性执行：读策略 → 查 CH → 判阈值 → 写回 → 推送 |
| `internal/application/upstreambridge` | 策略 SQL 翻译、阈值判定、状态机、AM 载荷（含单元测试） |

关键行为：标签列在前、指标在最后一列；`resolved` 带 episode 起点；
连续 2 轮正常才恢复；恢复后 3 轮冷却。差异是状态存在 JSON 文件（`/var/lib/alert-bridge/state.json`），
每轮原子写回。

### 106 上的部署

```
/opt/ki-alarm-bridge/alert-bridge     # 静态 linux/amd64 二进制
/opt/ki-alarm-bridge/run.sh           # cron 入口：flock + 日志 /var/log/alert-bridge.log
/etc/alert-bridge.env                 # 0600：MySQL DSN、CH、平台地址与凭据
# crontab: * * * * * /opt/ki-alarm-bridge/run.sh
```

**CH 访问方式**：Kylin 的 ClickHouse 只在 `default/networks/ip`（127.0.0.1 与 Pod 网段）允许连接，
宿主机直连 HTTP 会 `AUTHENTICATION_FAILED`。所以桥上默认走 `-ch-pod`（`kubectl exec` 进 CH Pod，
）；HTTP 方式（`-ch-url`）保留给将来网络放开的场景。

**口径核对**：切换时用 `-dry-run` 与新二进制对比，输出一致——
`{"policies":40,"evaluated":29,"skipped":11,"events":0}`。

**端到端验证**：临时把 `collect_sender.dropped` 阈值降到必然触发，跑一轮得到
`events:6 / pushed:6 / firing:6`，CH 落 6 行、平台建 6 个 firing 实例；阈值复原后两轮
`recovered:6`，平台自动转 resolved。测试实例与 CH 行已按外键顺序清理。

**python 原型已移除**：106 上的 `/opt/ki-alarm-eval`、`/var/lib/ki-alarm-eval` 与日志一并删除，
仓库里的 `deploy/kylin106/alarm_eval.py` / `run.sh` 也删了（历史版本见 git）。现在只有 Go 版在读策略、写回、推送。

### DeepFlow（43）为什么没接

43 的 DeepFlow 是 CE：`ext_metrics.metrics` **0 行**，且策略 `query_params` 指向的 `deepflow_tenant`
库在该部署里根本不存在。二进制可以直接复用到 43，但在有数据之前接上去只会产生零事件，
所以这一步先不做；等 agent 的系统指标真正写进 `ext_metrics` 再上 CronJob。
## 已知限制

- **flow_tag 索引已补，但只覆盖 `tag_string_names`**：int 标签（`tag_int_names/values`）目前为空，未写 `_int` 相关记录。
  另外这 4 张表是「我们自己」建的（ingester 从不写 alert_event，所以本来不存在），TTL 与官方一致为 72h。
- **11 条策略不评估**：其中 10 条依赖 EE 内部事件（采集器失联/授权到期等），要接得先有 agent 心跳或授权文件数据源；
  `采集器重启` 走 `PROM_SQL`，评估器暂未实现 PromQL 分支（querier `/prom/api/v1/query_range` 可用，可后续补）。
- **UI 视觉未验证**：106 的 Web 需要 IAM 登录，本机没有账号；只在数据层用前端同款 SQL（`SELECT COUNT(1) FROM event.alert_event`）验证过。
- **清理注意**：`DELETE FROM event.alert_event` 在 Distributed 表上不支持（错误码 36），要在每个分片的
  `event.alert_event_local` 上做 `ALTER TABLE … DELETE … SETTINGS mutations_sync=1`。
