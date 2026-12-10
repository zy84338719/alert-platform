# alert-platform 在 43 集群（k3s43）的部署套件

本目录是 **43 环境的落地件**：kubectl 上下文 `k3s43`，三台 aarch64 节点
`10.60.226.43/44/45`（Ubuntu 24.04，k3s v1.32.5）。上游 `deploy/helm` 保持原样未改。

## 该环境的硬约束（决定了这里的每个选择）

| 约束 | 影响 |
|---|---|
| 节点**拉不到任何镜像**（无 registry 可达）；办公网只能访问「节点 IP + NodePort」 | 镜像必须本机构建后**逐节点离线灌入 containerd**，`imagePullPolicy: Never`；不用 Ingress，改 NodePort |
| 集群已有共享 PostgreSQL（`argus` 命名空间 `argus-pg`）与 3 节点 Kafka（`kafka/kafka:9092`） | 复用，不再自带中间件（按既定选型：PG/Kafka 复用共享实例） |
| 无 Helm CLI | 用本目录的纯清单 `kubectl apply`，不引入 chart 依赖 |

## 组成

| 文件 | 说明 |
|---|---|
| `00-namespace.yaml` | 命名空间 `alert-platform` |
| `10-config.yaml` | ConfigMap：共享 Kafka 地址、topic、consumer group、监听地址 |
| `20-migrate-job.yaml` | schema 迁移 Job（幂等；镜像内置 `migrations/`） |
| `30-api.yaml` | 控制面 API + 内置控制台（Deployment×2 + **NodePort 30707**） |
| `40-worker.yaml` | `WORKER_PROFILE=all`×1（relay/notifier/escalation/维护循环，DB 租约单写）+ `WORKER_PROFILE=processor`×2（只消费，按分区扩） |
| `import-image.sh` | `docker save → kubectl cp → k3s ctr images import` 逐节点灌镜像 |

## 部署（可复现）

```bash
# 1) 本机交叉编译 + 建镜像（不拉 golang 基础镜像，避免 docker.io 不可达）
cd <repo>
V=$(git rev-parse --short HEAD)   # /version 会逐字等于这个提交号
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath \
  -ldflags "-s -w -X main.version=$V" -o .dev/dist/bin/alert-api ./cmd/alert-api   # worker/edge/migrate 同法
cp -R etc migrations .dev/dist/
# 镜像 tag 固定用 release：清单里不写提交号，避免"改清单 → main 前移 → /version 又对不上"的死循环
docker build --platform linux/arm64 -t alert-platform:release .dev/dist

# 2) 灌镜像到三个节点（tag 固定 + pullPolicy: Never，所以每次换镜像后必须重导 + rollout restart）
IMG=alert-platform:release bash deploy/k3s43/import-image.sh

# 3) PG 凭据（out-of-band，不落仓库）：在共享 PG 里建库/角色后写 Secret
kubectl -n alert-platform create secret generic alert-pg \
  --from-literal=dsn='postgres://alert:<口令>@argus-pg.argus.svc.cluster.local:5432/alert_platform?sslmode=disable'

# 4) 应用
kubectl apply -f deploy/k3s43/00-namespace.yaml -f deploy/k3s43/10-config.yaml \
  -f deploy/k3s43/20-migrate-job.yaml
kubectl -n alert-platform wait --for=condition=complete job/alert-platform-migrate --timeout=180s
kubectl apply -f deploy/k3s43/30-api.yaml -f deploy/k3s43/40-worker.yaml
```

## 访问

- 控制台：<http://10.60.226.43:30707/console>
- API：`http://10.60.226.43:30707/`（`/healthz`、`/readyz`、`/livez`、`/version`、`/metrics`）
- 需要 Bearer 令牌；控制台令牌存在 Secret `alert-console-token`（`token`/actor=`ops-admin`，platform_admin）：
  ```bash
  kubectl -n alert-platform get secret alert-console-token -o jsonpath='{.data.token}' | base64 -d
  ```
  令牌哈希按 `sha256("platform-token/v1|" + token)` 入 `platform_tokens`；轮换时删行重铸。
- 指标：worker 侧 `alert-platform-worker-metrics.alert-platform.svc:8081/metrics`（ClusterIP，供 Prometheus 抓）

## 已核对的状态（2026-12-08）

- 镜像 tag 统一为 `alert-platform:release`（内容由构建时的提交决定，`/version` 即该提交号），三节点 containerd digest 与本机一致。
- 迁移 Job 输出 `schema version 23`（含 0022 correlation 索引、0023 alert_rules），`/readyz` 200，`/version` 逐字等于构建所用提交号。
- 冒烟：注册来源 → `POST /ingest/v1/events:batch` 202 → `event_receipts=3`、`alert_instances=3`（firing）。
- `alert_platform_consumer_lag{group="alert-worker-k3s43",topic="alert.events"} = 0`。
- 重启/重导顺序：`import-image.sh` → `kubectl rollout restart`（tag 固定 + pullPolicy Never，**不重启不会换镜像**）。

## 与上游差异 / 已知边界

- **未接 ClickHouse**：`ALERT_CLICKHOUSE_URL` 为空 ⇒ 归档与 PG↔CH 对账循环不启动，历史查询只走 PG 窗口。
- **未接 Prometheus**：`ALERT_PROMETHEUS_URL` 为空 ⇒ 控制台「指标中心」返回 503（fail-closed）。
- **未启用 Edge**：`alert-edge` 需要上行身份（`ALERT_EDGE_UPLINK_TOKEN` / 来源令牌）与 WAL 卷，本环境未下发。
- **PG 为共享实例**：库 `alert_platform` 与角色 `alert` 独立于 `argus` 业务库；`sslmode=disable`
  （内网明文，日志有 WARN，生产需改 `verify-full`）。
- **Kafka 为共享集群**：topic `alert.events/alert.dlq.v1/alert.lifecycle.v1` 各 6 分区、RF=1。
  扩分区会改变 key→partition 映射，低峰操作（见 `docs/12` 容量 runbook）。
- 节点重启/k3s 重装后需重跑 `import-image.sh`（镜像只在 containerd content store）。
- 控制台静态页在 `/console`；根路径 `/` 返回 302 跳转到 `/console`。


## 监控告警聚合接入（各平台指标 → 统一告警）

目标：把集群里各平台（监控栈、业务命名空间、节点、SLO）的指标告警统一汇聚到 alert-platform，
由其做去重、关联合并、路由/静默与通知，而不是每个栈各发一套。

### 现状盘点（2026-12-08 实测）

| 数据源 | 位置 | 接入方式 | 状态 |
|---|---|---|---|
| Prometheus / Alertmanager（kube-prometheus-stack） | `monitoring`，AM 3 副本 | Alertmanager webhook | ✅ 已接（本文件） |
| PrometheusRule 规则集（13 组：kube-prometheus / infra-business / infra-nodes / infra-slo …） | `monitoring` | 随 AM 汇聚 | ✅ 已随上一条进入 |
| DeepFlow（CE） | `deepflow` | 无原生推送（企业版能力） | ⛔ 未接；`event.alert_event` 近 24h 0 条，本环境也未配告警策略 |
| HUATUO | 未部署 | — | ⛔ 无 |
| OpenTelemetry（otel-agent） | `open-telemetry` | 仅 trace/指标采集，无告警 | ⛔ 无告警面 |

### 1) 注册 Alertmanager 来源（token 只返回一次）

```bash
TOKEN=$(kubectl -n alert-platform get secret alert-console-token -o jsonpath='{.data.token}' | base64 -d)
curl -sS -X POST http://10.60.226.43:30707/sources/v1 \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"k3s43-prometheus","source_type":2,"vendor_version":"v2","cluster_id":"k3s43"}'
# → data.credential_token（aps_…），只出现一次
```

`source_type` 必须是**数值枚举**（1=deepflow、2=alertmanager、3=huatuo、4=custom），传字符串会 400。

### 2) Alertmanager 增加投递路由

改 `monitoring/alertmanager-main` Secret 的 `alertmanager.yaml`（即 operator 的基线配置）：

```yaml
route:
  routes:
    # 放在 routes 最前面 + continue: true：先送平台，再走原有 ops 路由，不改现有通知行为
    - receiver: 'alert-platform'
      continue: true
      matchers:
        - severity =~ "warning|critical"
        - alertname !~ "Watchdog|InfoInhibitor|CPUThrottlingHigh"
      group_wait: 30s
      group_interval: 5m
      repeat_interval: 4h
receivers:
  - name: 'alert-platform'
    webhook_configs:
      - url: 'http://alert-platform-api.alert-platform.svc.cluster.local/ingest/external/alertmanager/v1/events'
        send_resolved: true
        max_alerts: 0
        http_config:
          authorization:
            type: Bearer
            credentials: '<上一步的 aps_ 令牌>'
```

改完校验并热加载（容器根文件系统只读，`/tmp` 不能写）：

```bash
# 用同镜像起临时 Pod 跑 amtool check-config；再 patch Secret；然后 POST /-/reload
kubectl -n monitoring patch secret alertmanager-main --type=merge \
  -p "{\"data\":{\"alertmanager.yaml\":\"$(base64 -i am-new.yaml | tr -d '\\n')\"}}"
curl -X POST http://10.60.226.43:32597/-/reload     # NodePort 32597 = AM 9093
```

> 坑：改 Secret 后 operator 会重写 `alertmanager-main-generated`，但 **Pod 里的挂载文件不会立刻变化、
> AM 也不会自动重载**；必须显式 `POST /-/reload`。另外该 Secret 是 chart/Argo 的配置源，
> 上游升级可能覆盖——长期做法是给 Alertmanager CR 加 `alertmanagerConfigSelector` 并改用
> `AlertmanagerConfig` CR。

### 3) 指标中心接 Prometheus

```bash
kubectl -n alert-platform patch configmap alert-platform-env --type=merge \
  -p '{"data":{"ALERT_PROMETHEUS_URL":"http://prometheus-k8s.monitoring.svc.cluster.local:9090"}}'
kubectl -n alert-platform rollout restart deploy/alert-platform-api
```

之前 `/metrics/v1/catalog` 返回 503（fail-closed）；接上后 200，控制台「指标」页可用（21 个指标）。

### 4) 验证

```bash
# 平台侧：实例数应从个位数涨到两百以上，且 API 日志出现 vendor batch accepted
kubectl -n argus exec argus-pg-546b58b6fc-6nlw8 -- psql -U alert -d alert_platform \
  -qtAc "select count(*) from alert_instances"
kubectl -n alert-platform logs deploy/alert-platform-api | grep 'vendor batch accepted' | tail

# 合并验证：同一 pod/service 的两条告警应合成 1 个 incident，证据可查
kubectl -n argus exec argus-pg-546b58b6fc-6nlw8 -- psql -U alert -d alert_platform -qtAc \
  "select incident_id::text, count(*) from incident_alerts group by 1 having count(*)>1"
```

实测结果：AM 推来 89+ 批次、实例 8 → 203+；人为推两条同 Pod 告警（DemoCPUHigh / DemoLatencyHigh）
被合成 1 个 incident，`relation_type=auto_correlated`，证据为
`uid_graph pod:demo-pod-uid-1`、`pod:demo-shop/checkout-…`、`service:demo-shop/checkout`、
`time_window starts within 10m`。

### 5) 已知问题与降噪建议

- **关联窗口**：合并要求两条告警起点相差 ≤10 分钟且共享身份 token（pod/service/node 标签）。
  集群里积压的历史告警起点相差数小时，不会互相合并——新建告警才会聚合，这是确定性规则的设计。
- **噪声占比高**：380 条活跃告警里 test-protocol(59)/sp3-cyq(52)/bench-test(21)/http2-test(15) 等
  测试命名空间占大头。建议在 AM 路由侧直接按 namespace 排除，或在平台侧用静默/路由策略治理。
- **AM 自带的邮件通道当前是坏的**：`smtp_smarthost 10.60.226.43:2525` 返回
  `452 Sender address blocked by rate limit`，ops 收不到邮件。接入平台后可以把通知改由平台统一发，
  或先修 smarthost 限流。
- **DeepFlow 桥接**（若需要）：CE 无推送端点，可在 `event.alert_event` 上做增量导出
  （按 `time` 游标）转成 `/ingest/external/deepflow/v7_2/events` 或 `/ingest/v1/events:batch` 的报文。


### 6) 降噪（2026-12-08 实测）

**杠杆选在入口**：平台的 `silences` 只作用于通知投递（routing 包注释：route → silence → outbox），
不减少告警与 Incident，所以降噪必须做在 Alertmanager 路由 matcher 上。

最终生效的三条 matcher（`routes[0] = alert-platform`，`continue: true`）：

```yaml
matchers:
  - severity =~ "warning|critical"
  - alertname !~ "Watchdog|InfoInhibitor|CPUThrottlingHigh|SmokeInsights.*|SmokePodLogErrorsHigh"
  - namespace !~ "^(test-.*|bench-.*|sp3-.*|http2-test|nginx-test.*|tcp-zero-window|tcp-retransmission-ratio|app-connect-ratio|app-abnormal-ratio|.*-demo.*)$"
```

效果（2026-12-08 15:25–15:35）：

| 指标 | 前 | 后 |
|---|---|---|
| AM 活跃告警 | 387 | 110（过滤 277：测试命名空间 213 / severity=info 55 / 自检类 9） |
| 平台实例 | 360 | **134**（firing 117） |
| 降噪后 3 分钟新增噪声 | — | **0** |

历史噪声清理：删掉 228 个测试/演示实例及其 incident（含 240 条 transitions、546 条 escalations），
删前用 `pg_dump --data-only -t alert_instances -t incidents -t incident_alerts` 备份到
`/tmp/alert_backup_*.sql.gz`。

⚠ 两个坑：
- `event_receipts` 未删（无命名空间列，且是幂等凭据）。同一告警指纹在 **7 天**（`ALERT_RETENTION_RECEIPTS=168h`）
  内若重新被排除后放开，会被 receipts 去重而不重建；过期后自然恢复。
- Alertmanager 会把 matcher 规范化成 `namespace!~"..."`（**没有空格**），用 `grep "namespace !~"` 验证会误判为"未加载"。
  另外配置是**逐副本**加载的，改完 Secret 要对三个副本各自 `POST /-/reload`（或等 config-reloader 触发后再验一次 API）。

**剩余 117 条 firing 的构成**（都是真实信号，不建议再机械过滤）：
cluster-scoped 77（NodeSystemdServiceFailed 19、NodeClockNotSynchronising 8、RdInsights* 12、InfraGitOps* 12…）、
`fuxi` 29（KubePodCrashLooping / KubeDeploymentReplicasMismatch 集中在 fuxi 这个业务命名空间）、
`default` 3、`rainbow-bridge` 2、`bianque` 2、`kube-system` 2、`monitoring` 1（AlertmanagerFailedToSendAlerts，正是上面那个 SMTP 限流）。


## 7) 规则配置、可视化与指标中心联动（2026-12-08）

### 规则配置（平台侧指标规则）

控制台新增「规则」页（`#/rules`），API `/rules/v1`（GET/POST/PATCH/DELETE，
权限 `policies:read`/`policies:write`，写操作落审计）。规则 = **白名单指标 + 比较条件 + 持续时间**：

```bash
TOKEN=$(kubectl -n alert-platform get secret alert-console-token -o jsonpath='{.data.token}' | base64 -d)
curl -sS -X POST http://10.60.226.43:30707/rules/v1 \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"摄入速率偏低","metric":"ingest_events_rate","comparator":"lt","threshold":5,
       "for_seconds":30,"severity":"WARNING","namespace":"alert-platform","cluster_id":"k3s43"}'
```

- 指标必须来自 `/metrics/v1/catalog` 白名单（**不接受任何前端 PromQL**）；实测非法指标返回
  `400 invalid rule: unknown metric …`。
- worker 维护 profile 每 30s 评估（`rule-engine`，单飞租约 `rule.engine`）：取 worst series，
  要求整个 `for_seconds` 窗口都满足条件；命中/恢复各发一条**边沿事件**，经 `ingest.PushBatch`
  回灌同一告警链路 —— 去重、指纹状态机、关联、Incident、通知全部复用。
- 规则命中的告警归属租户下 CUSTOM 来源 `platform-rule-engine`。
- 停用/删除规则会补发一条 RESOLVED（否则告警会一直 firing）。
- 实测：新建 → 下一轮 tick 出 `摄入速率偏低 | firing`（仅 1 条实例）→ 停用 → 同一条变 `resolved`。

### 可视化

- **总览**新增：近 1 小时趋势（摄入速率 / 消费延迟 / 处理 P95，SVG 迷你折线）+ 活跃告警按命名空间分布（条形）。
- **指标中心**保留指标下拉 + 时间窗/步长 + 折线，多数指标可直接联动上面的趋势卡。

### 让 Prometheus 抓平台自身指标（可视化与规则的前提）

指标中心/规则引擎都读 `ALERT_PROMETHEUS_URL`；但**平台自身指标要先被 Prometheus 抓取**：

```bash
kubectl apply -f deploy/k3s43/50-servicemonitor.yaml   # api:8080/metrics + worker:8081/metrics
kubectl apply -f deploy/k3s43/55-prometheus-rbac.yaml  # Role/RoleBinding：list/watch services/endpoints/pods
```

⚠ 两个实测坑：

1. **RBAC 必须补**。operator 会按 ServiceMonitor 生成 job，但 Prometheus 的 SA
   （`monitoring/prometheus-k8s`）在这套集群里只有部分命名空间的授权，缺 RoleBinding 时
   `/api/v1/targets` 里根本没有我们的 target，日志报
   `cannot list resource "services" … in the namespace "alert-platform"`。生成配置里能看到 job ≠ 抓得到。
2. **ServiceMonitor 改动要等 operator 重新生成 + Prometheus reload**（约 30–60s），别拿"配置里有 job"当"已生效"。

### 本次顺带修复的两个真 bug

1. **租约抢锁**：`postgres.Store.AcquireLease/ReleaseLease` 是**硬编码到 `escalation.correlate`** 的
   （AUD-008 专用），把它当通用租约传给新循环，两个组件会抢同一行、新循环永远拿不到 tick（表现为"引擎启动了但一直不评估"）。
   新增 `postgres.NamedLeaser`（按 `AcquireNamedLease`/`ReleaseNamedLease` 绑定租约名），规则引擎用 `rule.engine`。
2. **指标中心 NaN 500**：`histogram_quantile` 在空桶时返回 `NaN`，`encoding/json` 不支持 NaN →
   请求 **panic 成 500**，等于 `processor_p95`/`ingest_batch_p95` 这两个最该看的延迟指标一直不可用。
   现在在 `metricsquery.Query` 里过滤 NaN/±Inf 点，整条都无效则丢弃该 series（附单测）。


### 告警"变 stale"的坑（2026-12-08 实测）

平台用 `ALERT_STALE_AFTER` 判"源静默"：来源超过该时长没上报，它名下所有活跃告警转 `stale`。
本环境最初沿用 chart 默认 **5m**，而 Alertmanager 是按变化推送、平台路由 `repeat_interval` 是
**4h** —— 结果每次推完 5 分钟，全部告警集体变 stale，控制台看着像没数据（实测 125 条全 stale）。

修正：

| 配置 | 值 | 说明 |
|---|---|---|
| `ALERT_STALE_AFTER`（ConfigMap `alert-platform-env`） | `5m` → **`6h`** | 必须显著大于 AM 的 repeat_interval |
| AM 平台路由 `repeat_interval` | `4h` → **`15m`** | 定期刷新 last_seen，让告警保持 firing |

⚠ 一个已踩的细节：**缩短 repeat_interval 不会让 AM 立刻重发已在 nflog 里排期的组**
（nextFire 是发送时按当时的 repeat_interval 算的，改配置只影响之后的新组）。
所以改完配置后，历史告警要等原 4h 排期到点才会重新上报；急着复位只能清 nflog（会连带静默状态，慎用）。



### 幽灵告警清理（2026-12-08）

降噪前窗口灌进来、且因 AM nflog 排期而长期停在 `stale` 的 122 条实例已清理
（连带 120 个 incident、122 条 link、244 条 transition、1193 条 escalation）。
删前备份：`/tmp/alert_backup_stale_*.sql.gz`（`pg_dump --data-only` 四个表）。
保留 21 条 `resolved` 历史与 4 条真实 firing（KubeAPIErrorBudgetBurn / KubeCPUOvercommit /
KubePodNotReady(default) / NodeDiskIOSaturation）。

> 为什么不担心"AM 之后补发会缺数据"：Alertmanager 每次通知都会重算 firing 告警的 `endsAt`
> （now+resolve_timeout），webhook body 每次不同 → 批次 id/transport id 不同 → 不会被 receipts 去重，
> 补发时会重新建实例。


### Prometheus 抓取：ServiceMonitor + RBAC（2026-12-08 补齐并验证）

43 环境的两个 CRD 对象 + 命名空间授权：

| 对象 | 作用 |
|---|---|
| `ServiceMonitor alert-platform-api`（monitoring） | 抓 `alert-platform-api` Service 的 `http`(:8080)/metrics |
| `ServiceMonitor alert-platform-worker`（monitoring） | 抓 `alert-platform-worker-metrics` Service 的 `health`(:8081)/metrics |
| `Role/RoleBinding prometheus-discovery`（alert-platform） | 允许 `monitoring/prometheus-k8s` list/watch 本命名空间的 services/endpoints/pods |

清单：`50-servicemonitor.yaml`、`55-prometheus-rbac.yaml`。**缺 RBAC 时** operator 照样生成 job，
但 Prometheus 发现不到 target，日志报
`cannot list resource "services" … in the namespace "alert-platform"`——"配置里有 job" ≠ "抓得到"。

> 覆盖修正：`worker-metrics` Service 原先只选 `component=worker`，**两个 worker-processor 副本的
> /metrics 从来没被采集**（而 `consumer_lag`、`processor_*_total` 正是在它们身上）。现在 worker 与
> processor 的 pod 模板统一打 `app.kubernetes.io/metrics: "true"`，Service 与 ServiceMonitor 都按这个
> 标签选，5 个 target（2 api + 1 worker + 2 processor）全部 `up=1`。

验证（2026-12-08 16:30）：

```bash
curl -sG http://10.60.226.43:30145/api/v1/query --data-urlencode 'query=up{namespace="alert-platform"}'
# → 5 series, 全部 1
curl -sG http://10.60.226.43:30145/api/v1/query --data-urlencode 'query=alert_platform_consumer_lag'
# → {pod="alert-platform-worker-processor-…", topic="alert.events"} 0
```

⚠ `consumer_lag`/`processor_*` 只在**有事件流过**时才产生序列（消费者抓取时才上报 lag），
所以空载时这些指标查不到是正常的，推一条事件即可复现。


### 8) 通知渠道与升级阶梯（2026-12-08 打通并验证）

平台侧通知链路：告警状态变化 → `notification_outbox` → worker notifier → 渠道（webhook/feishu/dingtalk）。
没有任何渠道时，聚合得再好也没人收到；这里把一个默认 webhook 渠道接到了验证用 sink
（`alert-platform/notify-sink`，代码见本机 `.dev/sink/`，仅作验证，未入库）。

```bash
# 两个开关都要开：api 侧是"创建渠道时的 SSRF 主机校验"，worker 侧是"发送时的拨号守卫"
kubectl -n alert-platform patch configmap alert-platform-env --type=merge \
  -p '{"data":{"ALERT_ALLOW_PRIVATE_CHANNELS":"true"}}'
kubectl -n alert-platform rollout restart deploy/alert-platform-api deploy/alert-platform-worker

curl -sS -X POST http://10.60.226.43:30707/channels/v1 \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"k3s43-notify-sink","type":"webhook",
       "webhook_url":"http://notify-sink.alert-platform.svc.cluster.local:8080/hook","is_default":true}'
```

⚠ **踩坑**：只重启 worker 不够——创建渠道时 api 侧就会拒（`webhook_url host "…" is not allowed (SSRF, T-013)`），
两个 Deployment 都得读新配置。`ALERT_ALLOW_PRIVATE_CHANNELS` 是 dev/内网专用，生产别开。

验证：sink 收到的 webhook 载荷（webhook 类型转发完整 routing payload）：

```json
{"labels":{"rule":"摄入速率偏低","metric":"ingest_events_rate","threshold":"< 5"},
 "message":"[alert-platform] firing 摄入速率偏低 severity=SEVERITY_WARNING … instance=… policy_version=0",
 "severity":"SEVERITY_WARNING","alert_name":"摄入速率偏低","silenced_by":"","notification_type":"firing"}
```

`notification_outbox` 33 条全部 `sent`、attempts=1。要接真实目的地，把 `webhook_url` 换成
飞书/钉钉机器人（`type` 改 `feishu`/`dingtalk`，会自动包 vendor envelope 并校验 `code/errcode`）。

#### 顺带修的两个升级阶梯缺陷

1. **只按"未确认"升级，不看告警是否还活着**：43 个 open incident 里 34 个的关联告警**全部 resolved**，
   却一直按 5 分钟升级到 **stage 25**（603 条 escalation）。incident 不会随告警 resolve 自动关闭，
   所以永远留在 open。修复：`EscalatableIncidents`/`EscalationPreview` 增加
   "至少一条关联告警 `monitor_state <> 'resolved'`" 的 EXISTS 守卫。
2. **阶梯没有上限**：给 `escalation.MaxStage = 5`，到顶后停止呼叫（incident 仍 open、仍进质量统计）。

验证：修复后 6 分钟窗口 `escalated_with_active_alerts=9 / without=0`；再观察 4 分钟总量
625→627 后持平；sink 上最后只见到 stage-2、stage-5 两条，之后安静。

> 仍未做（产品决策）：incident 全量告警 resolved 后**自动关闭**（现在只停升级，状态仍 open）。


### 9) incident 自动关闭（2026-12-08）

告警 resolve 只改 `monitor_state`；escalation 守卫只让它"不再呼叫"。incident 自己没有出口，
所以一直停在 `open`（43 环境曾积到 44 个 open，其中 34 个关联告警全部 resolved）。

新增巡检 `incident-autoclose`（worker maintenance profile，单飞租约 `incident.autoclose`，每 30s）：

```sql
UPDATE incidents i SET status='closed', close_reason='auto_resolved', closed_at=now(), ...
WHERE i.status IN ('open','acknowledged','mitigated')
  AND EXISTS (SELECT 1 FROM incident_alerts ia WHERE ia.incident_id=i.id)          -- 无关联的异常不动
  AND NOT EXISTS (... a.monitor_state <> 'resolved' ...)                            -- 全部已 resolved
  AND COALESCE(max(a.last_transition_at), i.updated_at) < now() - grace             -- 稳定超过 grace
```

- grace 由 `ALERT_INCIDENT_AUTOCLOSE_AFTER` 控制，默认 `10m`，`<=0` 关闭功能；挡"刚 resolve 又复燃"的抖动
- `close_reason='auto_resolved'` 与合并关闭的 `auto_merged` 区分
- **不发通知**：告警 resolved 时已通知过，自动关闭只是收口

实测：部署后 40s 内关闭 35 个 → `open 44 → 9`、`closed 37（auto_resolved 35 + auto_merged 2）`，
剩 9 个正是仍有 firing 告警的（与升级守卫挑出的 9 个一致）。


### 10) incident 自动关闭 + GET 过滤修复（2026-12-08 收尾）

**自动关闭**（`feat/incident-autoclose`，提交 `8fad425`）：见上一节。实测 `open 44 → 9`、
`closed 37（auto_resolved 35 + auto_merged 2）`。

**GET 列表接口忽略查询参数**（`fix/http-get-filters`，提交 `2229a4e`）：
IDL 里字段声明为 `(api.query)`，但 hz 生成的结构体只有 protobuf/json tag、**没有 hertz query tag**，
`BindAndValidate` 不会填充 ⇒ `status`/`state`/`severity`/`page_size` 全被静默丢弃
（`/incidents/v1?status=open` 返回 46 条而库里只有 9，首页"严重告警"恒等于总数）。

修复：加 `queryStr/queryInt`（IDL 值优先、回退 `c.Query`），`ListIncidents` 与 `ListAlerts` 改用它。
修复后实测：incidents `open 9 / closed 37`；alerts `活跃 11 / resolved 37 / WARNING 10 / CRITICAL 1`；
`page_size=2` 正常分页。**以后新增 GET 列表接口必须显式读取 query 参数。**


### 11) 控制台易用性迭代（2026-12-08）

| 页面 | 改造 |
|---|---|
| 告警 | 来源改**下拉**（原来让运维填裸 UUID）、名称模糊查询、25 条/页分页 + 总数、自动刷新 10s |
| Incident | 状态 tabs（全部/打开/已确认/已缓解/已关闭）、分页、ACK 带 toast 与失败原因、详情入口 |
| 指标中心 | 自动刷新 15s、图表下新增 当前/峰值/均值/样本点数 |
| 总览 | 每 30s 自动刷新（趋势 + 分布），标题上标注 |
| 通用 | `toast()` 轻提示；`startRefresh/stopRefresh` 统一定时器并在路由切换时清理（否则后台页会一直轮询） |

浏览器实机回归（f02860f-ui1）：告警 9 条且分页文案正确、名称搜 `Kube` 过滤到 3 条、
自动刷新勾选后提示「已开启自动刷新（10s）」；Incident 5 个 tab、open 页 8 个 ACK、分页正常；
指标页统计行 `当前 0.215 · 峰值 0.349 · 均值 0.148 · 样本 61 点`；总览 当前告警 9 / 严重 1 / open 8。

> 分支 `feat/console-usability`（`e5f0317`）。纯前端改动，镜像重导即可生效（console 是 go:embed 静态资源）。


### 12) 深挖：告警历史 episodes / 通知重发 / 审计过滤（2026-12-08）

**后端**
- `query.AlertFilter` 增加 `Fingerprint`；`state=all` 关闭状态过滤（详情页要看同一告警的历史）。
- **名称搜索语义修正**：原实现是 `name LIKE 'x%'`（前缀），而控制台标的是"包含匹配"。
  改成 `position(lower($n) in lower(name)) > 0` —— 真子串匹配，且没有 LIKE 元字符问题
  （先试过 `ILIKE … ESCAPE '\\'` + 手写转义，三层转义极易写错，最后选了无通配符方案）。
- `state` 白名单同步加 `all`（否则 400 `invalid state filter`）。

**控制台**
- 告警详情：新增「历史 episodes」表（同一 fingerprint 的所有出现，含 resolved），当前那条标"当前"。
- 通知记录：状态下拉 + 条数(50/100/200) + 对 **failed** 任务「重发」；接口对已发送任务返回 404
  `no failed notification with that id`，UI 会提示"只有 failed 任务可重发"。
- 审计：条数(100/200/500) + 操作者/关键字即时过滤（在已拉取记录内过滤，页脚给 命中/总数）。
- 静默：创建/撤销补 try/catch + toast（原先异常直接抛，页面无反馈）。

实测（f02860f-deep3）：`state=all&fingerprint=<fp>` → 3 个 episode（firing+resolved）；
名称搜 `odeSystem` 命中 2 条（子串匹配生效）；通知页 51 行、重发守卫 404；审计 17/17 → `rule` 8 条、
`channel` 1 条、`ops-admin` 10 条（并修掉了把拼接字符串长度当条数的计数 bug）。

### 13) 镜像 tag 策略：清单用稳定 tag，`/version` 用提交号（2026-12-08 定稿）

**问题**：早期清单里把镜像写成提交号（`alert-platform:9ef87aa`），于是出现死循环——
想让线上 `/version` 等于 main 的提交，就得把清单 tag 改成该提交；而改清单本身又产生新提交，
main 立刻前移一格，永远追不上。实际结果是「线上跑 `3293bec`、仓库清单写 `9ef87aa`」的一格漂移，
而且**仓库套件无法原样复现线上**。

**定稿**：

| 位置 | 取值 | 理由 |
|---|---|---|
| 清单 `image:`（20/30/40） | `alert-platform:release`（稳定，永不随提交变） | 部署套件可入库、可复现、不产生漂移 |
| 镜像内容 | 由构建时的提交决定（`docker build` 当天的工作区） | 谁构建谁负责，tag 不承担版本语义 |
| `/version` | `-X main.version=$(git rev-parse --short HEAD)` 烘焙进二进制 | 版本可追溯到**具体提交**，与镜像 tag 解耦 |

**发布一次的顺序**（`V` = 要发布的 main 提交）：

```bash
V=$(git rev-parse --short HEAD)
# 1) 交叉编译 + 打 release tag（tag 固定，版本来自 -X）
# 2) IMG=alert-platform:release bash deploy/k3s43/import-image.sh
# 3) 迁移（Job 模板不可变，先删再建）
kubectl -n alert-platform delete job alert-platform-migrate --ignore-not-found --wait=true
kubectl apply -f deploy/k3s43/20-migrate-job.yaml
kubectl -n alert-platform wait --for=condition=complete job/alert-platform-migrate --timeout=240s
# 4) 应用清单 + 重启（tag 不变，不重启不会换镜像）
kubectl apply -f deploy/k3s43/
kubectl -n alert-platform rollout restart deploy/alert-platform-api deploy/alert-platform-worker deploy/alert-platform-worker-processor
kubectl -n alert-platform rollout status deploy/alert-platform-api --timeout=240s
# 5) 验收：/version 必须逐字等于 $V
curl -sS http://10.60.226.43:30707/version
```

⚠ 由此产生的唯一语义变化：`/version` 对齐的是**构建所用提交**，而 main 之后可能再往前
（比如只改文档/清单的提交）。判断"线上是不是最新代码"要看 `git log --oneline $V..main`
是否只含非代码变更，不能只比 SHA。


### 14) 控制台企业级 UI 改造（2026-12-08）

原生静态 SPA（无构建链、go:embed）保持不引入任何依赖，但把"16 条平铺链接 + 37 行 CSS"
升级为可运维的控制台。改动集中在 `console/index.html`、`style.css`、`app.js`。

**信息架构**

| 改造 | 说明 |
|---|---|
| 左侧分组导航 | 监控与告警 / 策略与投递 / 运营与治理 / 平台，共 16 项；`aria-current="page"` 标当前项 |
| 页面标题与说明 | 每个视图有 `h1` 标题 + 一句话说明，`document.title` 随之变化（多标签时能区分） |
| 命令面板 | **⌘K / Ctrl+K** 模糊跳转（↑↓ 选择、Enter 打开、Esc 关闭）；`/` 聚焦当前页第一个筛选框 |
| 抽屉导航 | ≤900px 自动折叠，汉堡按钮展开、遮罩点击/Esc 关闭 |

**视觉系统**

- CSS 自定义属性（颜色/圆角/阴影/等宽字体）驱动全部组件，`[data-theme="dark"]` 一套 token 覆盖暗色。
- 主题默认跟随系统 `prefers-color-scheme`，手动切换后写 `localStorage` 记忆；切换时重绘图表（SVG 颜色在绘制时烘焙）。
- 语义色对比度按 AA 收：badge 用浅底 + 深字（原来白字压在橙底上只有 3:1）。
- `prefers-reduced-motion` 关闭动效；`@media print` 隐藏导航与操作列。

**统一状态与交互**

- 骨架屏 / 空态 / 错误横幅（带"重试"）三件套，由 `enhance()` 在渲染后统一处理，视图不再各写"加载中…"。
- 表格自动包进 `.table-wrap`：sticky 表头、横向滚动、`scope="col"`；不透明 ID 旁自动出现复制按钮。
- 时间统一 `<time datetime>` + 相对时间（"3 分钟前"），hover 显示绝对时间。
- `alert()`/`confirm()` 全部替换为：右下角可堆叠可关闭 toast（`aria-live`）、焦点管理到确认按钮的模态框（Esc 取消、Esc 后焦点回到原按钮）。
- 自动刷新状态上浮到顶栏：绿点动画 + "更新于 HH:MM:SS"，停止时明确显示"手动刷新"。

**已验证（本地桩服务 + 内置浏览器）**

| 项目 | 结果 |
|---|---|
| 16 个路由渲染 | 标题/说明/当前项正确，未捕获 JS 异常 **0** |
| 横向溢出（1280 / 820 / 390） | 全部 **0**（390 顶栏改两行后修复，原先 416px 溢出） |
| 表格容器 | 每个页面表格均被 `.table-wrap` 接管，窄屏在容器内滚动而非撑破页面 |
| 抽屉 | 390px 展开有遮罩、`aria-expanded` 同步、二次点击关闭 |
| 命令面板 | 16 项、输入 `inc` 过滤到 Incident、Enter 跳转 `#/incidents` |
| 确认弹层 | 标题/正文正确、初始焦点在危险按钮、Esc 关闭 |
| 主题 | 默认跟随系统（本机为 dark），切换后 `localStorage.ap_theme` 落盘且图表重绘 |

**本地预览（不连集群、不需要令牌）**

```bash
node .dev/ui-preview/server.js          # 同源桩数据：fixtures + /preview/<width>
open http://127.0.0.1:18777/console     # 任意令牌可登录（桩服务不校验）
open http://127.0.0.1:18777/preview/390 # 固定宽度 iframe，测媒体查询与溢出
```

> 桩服务只读仓库里的三个静态文件，所以**改完不重启**即可刷新看效果；它不属于部署件（`.dev/` 已忽略）。
> 真机回归仍需平台令牌：控制台登录框只接受 Secret `alert-console-token` 里的令牌。


### 15) 实况回归方法论（2026-12-09）

前几轮只验证"页面能打开、数据有显示"。这一轮改成**对着真值核**，抓出两个只有实况才暴露的问题。

#### A) 控制台 vs 数据库逐项对账

控制台每个数字都应当等于 PG 里的真值，否则它只是在"显示某些东西"：

```bash
# 数据库真值（共享 PG，argus 命名空间）
kubectl -n argus exec argus-pg-<pod> -- psql -U alert -d alert_platform -qtAc "
  select 'active_alerts', count(*) from alert_instances where monitor_state in ('pending','firing','stale')
  union all select 'incidents_open', count(*) from incidents where status='open'
  union all select 'rules', count(*) from alert_rules
  union all select 'channels', count(*) from notification_channels
  union all select 'sources', count(*) from alert_sources"
```

实测 8 项全部一致（活跃告警 32、firing 32、resolved 122、Incident open 23 / closed 129、
规则 1、渠道 1、来源 3、审计 33）。

#### B) 用真实凭据走完整 vendor 管道

拿 Alertmanager 配置里**平台来源自己的凭据**（从 `monitoring/alertmanager-main` Secret 里取，
只在 shell 变量内流转、不回显），打真实的 webhook 入口：

```bash
POST /ingest/external/alertmanager/v1/events  -> 202 + durable_batch_id
  → Kafka → worker → PG: alert_instances(firing) + incident_alerts + notification_outbox(sent)
  → 控制台：告警页能搜到、通知记录能看到那条 sent
```

这条链路证明了控制台看到的是**真的在流动的数据**，不是缓存的静态列表。
测完按外键顺序清理（outbox/attempt → transitions → links → incidents → instances），
并确认 `outbox_orphan / link_orphan / trans_orphan` 全为 0。

#### C) 浏览器走真实鉴权路径

之前的本地代理会**代注** Authorization，等于替控制台掩住了鉴权。改成转发浏览器自己的头，
并把真令牌植入该 origin 的 sessionStorage，再抓 fetch 头确认：

```
sessionStorage.ap_token = <48 位令牌>  →  fetch(/alerts/v1?page_size=25)
  → Authorization: Bearer <令牌>  →  200，26 行真实数据
```

#### 这轮抓到的两个真缺陷

| 缺陷 | 现象 | 根因 | 修复 |
|---|---|---|---|
| 策略版本页必现 400 | 点"查询"就报 `object_id must be a UUID` | object_id 是自由文本框且默认为空，接口要求 UUID | 改成按类型下拉真实对象；无对象时给可操作提示 |
| limit 静默降级 | `?limit=500` 只回 50 条、`?limit=1000` 只回 100 条 | 接受条件写成 `n <= cap`，超限的 n 被整段忽略 | 超限钳到上限（与 `/history/v1` 一致），并加回归测试 |

> 后者尤其阴险：调用方以为自己要了 500 条，实际拿到 50 条，且**没有任何提示**。
> 回归测试用"回退到旧逻辑后测试必须失败"验证过确实能抓到这个缺陷。


### 16) 凭据轮换 runbook（2026-12-09）

一次运维排查里用 `grep -n` 回显了含凭据的 Secret 内容，明文进了会话记录。
处置顺序是**先轮换消除影响，再把流程固化**，下面这套步骤已在这套集群上实测跑通。

#### A) 轮换前先做影响面自查

泄漏源如果是工具回显，先确认它流到了哪里，再决定要不要轮换：

```bash
# 1) 仓库：全历史字面量比对（不只看当前工作树）
git rev-list --all | xargs -I{} git grep -l -F -e "<明文值>" {} || echo "历史干净"

# 2) 集群：所有命名空间的 Secret 全量扫描（哈希比对，不回显明文）
kubectl get secrets -A -o json > /tmp/all-secrets.json
python3 - <<'PY'
import json,base64,hashlib,re
target=hashlib.sha256(open('/tmp/old_cred').read().strip().encode()).hexdigest()
for it in json.load(open('/tmp/all-secrets.json'))['items']:
    for k,v in (it.get('data') or {}).items():
        for tok in re.findall(rb'aps_[A-Za-z0-9_-]{20,}', base64.b64decode(v)):
            if hashlib.sha256(tok).hexdigest()==target:
                print('HIT', it['metadata']['namespace'], it['metadata']['name'], k)
PY
```

本次结论：git 全部 **24 个提交**中，四个值（两个旧、两个新）**均不存在**；集群 **261 个 Secret**
中没有任何一个仍持有旧值。本地会话归档里仍留着旧明文——那是运行态文件，不该删，
但对应的行已被吊销，值本身已失效。

#### B) 通用原则：零中断的切换顺序

| 步骤 | 动作 | 为什么 |
|---|---|---|
| 1 | 数据库**插入新行**，旧行保持 live | 新旧并存，此刻两端都可用 |
| 2 | 更新消费端（Secret / 配置） | 只影响"新请求用哪个值" |
| 3 | 验证消费端**实际生效** | Secret 改了 ≠ Pod 里的文件变了 |
| 4 | **最后**吊销旧行（`revoked_at=now()`） | 到这一步才真正切断旧凭据 |
| 5 | 复验：旧值 401、新值通、真实链路仍通 | 闭环 |

吊销一律 `revoked_at=now()`，不物理删除：两张表的主键本来就允许同一主体多行并存
（`platform_tokens` PK = `(tenant_id, actor_id, token_hash)`，`source_credentials` PK =
`(tenant_id, source_id, token_hash)`），留一行带吊销时间的记录，审计能查到"这个令牌什么时候被换掉"。

#### C) 两种凭据的哈希口径（算错就查不出来）

| 凭据 | 形态 | 存储哈希 |
|---|---|---|
| 平台令牌（控制台登录） | 48 位十六进制 | `sha256("platform-token/v1|" + token)`（`internal/application/authn/service.go`） |
| 来源摄入凭据（AM → 平台） | `aps_` + 48 位十六进制 | `sha256(token)`（`internal/application/sourcereg/service.go`，**无前缀**） |

#### D) 平台令牌轮换

```bash
NEW=$(openssl rand -hex 24)                       # 48 位十六进制
H=$(printf '%s' "platform-token/v1|$NEW" | shasum -a 256 | awk '{print $1}')

# 1) 并存：插入新行（旧行保持 live）
kubectl -n argus exec <pg-pod> -- psql -U alert -d alert_platform -qtAc \
  "insert into platform_tokens (tenant_id, actor_id, role, token_hash)
   values ('11112222-0000-0000-0000-000000000001','ops-admin','platform_admin','$H')"

# 2) 切消费端：只 patch 这一个键（Secret 里还有 actor，别用 create 整体覆盖）
kubectl -n alert-platform patch secret alert-console-token --type=merge \
  -p "{\"data\":{\"token\":\"$(printf '%s' "$NEW" | base64 -i | tr -d '\n')\"}}"

# 4) 吊销旧行
kubectl -n argus exec <pg-pod> -- psql -U alert -d alert_platform -qtAc \
  "update platform_tokens set revoked_at=now() where token_hash='<旧哈希>' and revoked_at is null"
```

#### E) Alertmanager 来源凭据轮换

```bash
NEW=$(printf 'aps_%s' "$(openssl rand -hex 24)")
H=$(printf '%s' "$NEW" | shasum -a 256 | awk '{print $1}')

# 1) 并存
kubectl -n argus exec <pg-pod> -- psql -U alert -d alert_platform -qtAc \
  "insert into source_credentials (tenant_id, source_id, token_hash)
   values ('11112222-0000-0000-0000-000000000001','<source_id>','$H')"

# 2) 改两个 Secret：基线明文 + generated gzip（内容必须一致）
kubectl -n monitoring get secret alertmanager-main -o jsonpath='{.data.alertmanager\.yaml}' | base64 -d > /tmp/am.yaml
sed -i '' "s|credentials: '<旧值>'|credentials: '$NEW'|" /tmp/am.yaml   # 只替换这一处
amtool check-config /tmp/am.yaml                                             # 用同镜像起临时 Pod 跑
gzip -c /tmp/am.yaml > /tmp/am.yaml.gz
kubectl -n monitoring patch secret alertmanager-main --type=merge \
  -p "{\"data\":{\"alertmanager.yaml\":\"$(base64 -i /tmp/am.yaml | tr -d '\n')\"}}"
kubectl -n monitoring patch secret alertmanager-main-generated --type=merge \
  -p "{\"data\":{\"alertmanager.yaml.gz\":\"$(base64 -i /tmp/am.yaml.gz | tr -d '\n')\"}}"

# 3) 等 kubelet 投影刷新（≤1min）+ config-reloader 自动 gunzip + POST /-/reload
# 4) 吊销旧行
kubectl -n argus exec <pg-pod> -- psql -U alert -d alert_platform -qtAc \
  "update source_credentials set revoked_at=now() where token_hash='<旧哈希>' and revoked_at is null"
```

#### F) 踩过的四个坑

| 坑 | 现象 | 结论 |
|---|---|---|
| 只改基线 Secret 不生效 | `monitoring/main` CR 的 `configSecret`/`configMaps` 都为空，operator 并不托管这份配置；Pod 读的是 `alertmanager-main-generated` 里的 gzip | **两个 Secret 必须一起改**，且解压后内容逐字节一致；改基线的意义只是防止将来被写回旧值 |
| 直接 SQL 吊销不会立刻生效 | 吊销后旧凭据仍能鉴权约 30 秒 | API 侧有鉴权缓存（`internal/application/sourcereg/cache.go`，正向缓存 TTL 30s）；只有走管理 API 的写操作才会清缓存，直接改库就等 TTL |
| 管道取值算哈希误报不一致 | 校验脚本报"Secret 与新凭据不一致"，实际配置是对的 | `grep`/`sed` 的输出带尾部换行，算哈希前必须 `tr -d '\n'` |
| `grep -n` 回显凭据 | 排查时明文进了会话记录 | 校验一律哈希比对；禁止对含凭据的文件用带 `-n`/`-c` 的 grep 直接回显 |

#### G) 验证清单（本次实测结果）

| 项目 | 结果 |
|---|---|
| 两个 Secret 的凭据哈希 | = 新哈希，且 ≠ 旧哈希；基线与 generated 解压后逐字节一致 |
| 三个 AM 副本的挂载文件 + `config_out` 渲染结果 | 全部 = 新哈希 |
| AM 进程内配置 | 三个副本均 `Loading configuration file` → `Completed loading`，无错误 |
| 旧凭据 | 吊销前 400（= 已过鉴权）；吊销 30s 后 **401**，6/6 轮，覆盖两个 API 副本 |
| 新凭据 | 400（空载荷 = 已过鉴权且不写库） |
| 吊销后 AM 真实推送 | main-2 `04:44:44` / main-1 `04:45:21` / main-0 `04:51:36` → **202**（main-0 由注入合成告警触发） |
| 集群 261 个 Secret 全量扫描 | 无任何 Secret 持有旧值；新值仅出现在 `alertmanager-main` 与 `alert-console-token` |
| git 全历史（24 提交）字面量比对 | 四个值均不在任何提交中 |

> 探针告警（`RotateCredProbeFinal`）用于给第三个 AM 副本补一条真实推送证据，测完按外键顺序清理，
> `outbox_orphan / link_orphan / trans_orphan` 均为 0。


### 17) 控制台主题脚本被自身 CSP 拦掉（2026-12-09 修复）

做控制台登录回归时发现：切到深色后刷新，页面回到浅色，而 `localStorage.ap_theme` 里明明还是 `dark`。

**根因**：平台给所有响应加了严格 CSP（`internal/infrastructure/platform/security.go`）：

```
script-src 'self'
```

没有 `'unsafe-inline'`、也没有 hash/nonce，所以 `index.html` 里那段**内联**主题引导脚本
（原本在 `<head>` 里同步执行、负责在首绘前把 `data-theme` 定下来）**从来没执行过**。
浏览器不会报错到 `console.*`（CSP 违规走 Log 域），所以这个失效一直静默。

受控实验（同一段种子代码，只改承载方式）：

| 形式 | 是否执行 |
|---|---|
| 内联 `<script>…` | **否**（标记属性根本没被写入） |
| 同源外部 `<script src="/__seed.js">` | **是** |

**影响**（三条都是代码注释里自我承诺的能力）：主题记忆刷新即丢；深色用户每次加载白闪
（这段脚本存在的唯一目的就是消除白闪）；「默认跟随系统 `prefers-color-scheme`」不生效。

**修法**：不改 CSP（`security_test.go` 断言了 `script-src 'self'`，收紧是有意的），
把脚本外置成 `console/theme.js`，与 `app.js` 同样用 `go:embed` 打进二进制，在 `<head>` 里
**同步**加载（不能加 `defer/async`，否则又赶不上首绘）。

**防回归**：`console_test.go` 新增两条断言——shell 里任何 `<script>` 必须带 `src`；
`/console/theme.js` 必须 200 且仍含 `ap_theme` / `prefers-color-scheme` / `data-theme`。
用「把内联脚本放回去，测试必须失败」验证过这两条确实能抓到。

> 教训：严格 CSP + 内联脚本 = 静默空操作。凡是「必须在首绘前跑」的逻辑，就别指望内联；
> 尤其别指望控制台会报错——CSP 违规不进 `console.*`，只能靠行为验证（改设置 → 刷新 → 看结果）。


### 18) 控制台传输与降级优化（2026-12-09）

先体检再动手。8 次采样的后端延迟（p50 / max）：

| 接口 | p50 | max |
|---|---|---|
| `/alerts/v1?page_size=25` | 28ms | 181ms |
| `/incidents/v1?status=open` | 19ms | 184ms |
| `/notifications/v1?status=failed` | 29ms | 231ms |
| `/audit/v1?limit=500` | 21ms | 181ms |
| `/metrics/v1/query` | 20ms | 159ms |

后端不是瓶颈（数据量也就几百行），所以没有为了"优化"去加索引。真正浪费在三处：

#### A) 静态资源不压缩

控制台四个文件原样出网，实测首屏 **113,059 B**。改成启动时一次性 gzip（嵌入字节在进程生命周期内不变，逐请求压缩纯属浪费 CPU）：

| 文件 | raw | gzip |
|---|---|---|
| app.js | 85,676 | **25,617** |
| style.css | 17,780 | **4,679** |
| index.html | 8,536 | **2,587** |
| theme.js | 1,067 | **664** |

首屏 **113,059 → 33,547 B（−70%）**。用 `Vary: Accept-Encoding` 防止共享缓存混用两种形态，`gzip;q=0` 时回退明文。

#### B) 全站 `no-store`，每次都重下

原来四个文件一律 `Cache-Control: no-store`。对入口是对的（它引用其他资源，必须与运行中的二进制一致），对资源是纯浪费。改成：

- `index.html` → `no-store`（入口永不复用）；
- 其余 → `Cache-Control: no-cache` + `ETag`（内容 sha256 前 8 字节）。

于是重复访问是 **304（几十字节）** 而不是 112KB；而新构建的字节变了，ETag 就变，自动回落 200 取新字节——"绝不发旧代码"这条不变量仍然成立，只是从"禁止缓存"换成了"按内容寻址"。

#### C) 单接口失败 → 整页白屏

首页 `views.home.render` 用 `Promise.all` 并发取 6 个接口，而 `route()` 的兜底是：

```js
view.render(main, parts[1]).catch((e) => { main.innerHTML = errorHTML("加载失败：" + e.message); });
```

即**任一接口 5xx/超时，整个总览被一张"加载失败"替换**——恰好是 on-call 最需要"看到哪些还在工作"的时刻。改成每个卡片独立降级：失败的那块显示 `—` + "接口不可用"，其余照常渲染。特别注意**不能显示 0**——0 会被读成"一切正常"，比报错更危险。

#### 防回归

`console_test.go` 新增三条：gzip 协商（含 `q=0` 拒绝）、ETag 304 与陈旧 ETag 回落 200、shell 必须 `no-store`。
把旧的 `console.go` 换回来跑，前两条必失败（`Content-Encoding = ""`、`no ETag`），恢复后全绿。


### 19) 轮询失败时保留最后成功时间（2026-12-09）

顶栏原本只有两种状态：`更新于 HH:MM:SS`（绿点跳动）和 `刷新失败`（绿点照样跳）。问题是后者把**时间戳抹掉了**——值班的人看到「刷新失败」，却不知道屏幕上这堆数字是 10 秒前的还是 40 分钟前的，只能盯着看它变不变。

改成失败时同时给出两件事：

```
刷新失败 · 上次成功 15:42:07
```

并且**失败时熄灭绿点**（原来还在跳，等于暗示"还是活的"）。失败原因挂在 `title` 上，悬停可看具体报错。没有成功过则显示 `尚未成功过`，不会伪造成一个时间。

改动集中在 `startRefresh`/`stampRefresh` 那一小块：把"最后一次成功时间"记在 `lastRefreshOK`，失败分支不再覆写它。

验证方式（本地代理造故障，红绿对照）：先正常加载一次让时间戳落下，再让所有数据接口返回 500，等一个轮询周期（30s）：

| | 旧 `app.js` | 新 `app.js` |
|---|---|---|
| 顶栏文案 | `刷新失败` | `刷新失败 · 上次成功 HH:MM:SS` |
| 绿点 | 仍在跳动 | 熄灭 |
| 能否判断数据有多旧 | 不能 | 能 |

#### 红绿测试顺带挖出更严重的一层：首页的失败分支本来是死代码

按上面的办法造故障时发现：旧版本在**全站数据接口 500** 的情况下，顶栏依然显示
`更新于 15:51:26` 并且绿点照跳。原因不在文案，在调用方：

```js
startRefresh(() => { loadHomeTrends(); loadHomeDist(); }, 30);
```

被轮询的两个加载器为了"一块坏了不影响别的块"把错误**全部内部 catch** 掉了，
于是 `fn()` 永远 resolve —— `stampRefresh` 照常执行，时间戳往前跑、绿点常亮，
而屏幕上的数字其实一动不动。也就是说旧代码里那句 `刷新失败` 在首页**根本不可能出现**，
比"抹掉时间"更糟：它是在**假装数据还新鲜**。

修法是让加载器如实回报：`loadHomeTrends` 返回成功条数，`loadHomeDist` 返回布尔；
轮询函数在**两者都失败**时抛出，失败分支才真正可达。

| 场景 | 旧版 | 新版 |
|---|---|---|
| 全部接口 500 | `更新于 15:51:26`（伪造新鲜） | `刷新失败 · 上次成功 15:52:54` |
| 绿点 | 常亮 | 熄灭 |
| 悬停 | 无提示 | `指标与告警分布均刷新失败` |
| 恢复后 | 一直"更新于" | 回到 `更新于 15:53:54`、绿点恢复 |

> 教训：把错误全部吞掉换"局部降级"，会让**上一层永远看不到失败**。降级要对用户降，
> 但对调用方必须如实上报——否则健康指示器就成了装饰。


### 21) 按块降级推广到全部视图（2026-12-09）

第 19 节只修了首页。其余视图仍是 `Promise.all` + `route()` 的兜底——**任一接口失败就把整页换成一张「加载失败」**。
六个站点逐个拆开，先判断"哪些块本来就是独立的"：

| 视图 | 块划分 | 降级行为 |
|---|---|---|
| 系统 `/system` | 来源清单 / Edge 心跳 | 两者互不牵连：来源挂了 Edge 照显，反之亦然 |
| 集群健康 `/edges` | 来源表（主体）+ Edge 缓冲列（增强） | Edge 挂了列显示 "—" 并加横幅；**来源挂了才整页报错**（那页就是来源表，没别的可显示） |
| 告警详情 `/alerts/:id` | 告警本体（主体）/ 状态时间线（次要） | 时间线挂了表格里写明"时间线不可用"，告警本体照常 |
| 路由 `/routes` | 路由列表（主体）/ 渠道下拉（表单用） | 渠道挂了下拉显示"（渠道列表不可用，暂时无法新建路由）"，路由列表照常 |
| 质量 `/quality` | 降噪对比 / 日滚存 | 各自独立报错，重算按钮仍可用 |
| 策略版本 `/governance` | 三类对象的可选列表 | 见下 |

实现是模块级两个小助手：`settle(p)` 把 Promise 变成 `{ok,val,err}`（保留错误消息，降级块才能说清楚**什么**坏了），
`blockError(what, err)` 渲染带「重试」的横幅。

`/governance` 是另一种毛病：它原本把异常 `catch` 成空数组，于是**接口 500 和"确实没有对象"长得一模一样**，
都显示"（当前没有可查的路由）"——会把人引去创建一个本来就存在的对象。现在按类型记录错误，下拉显示
"（路由列表不可用：500 …）"，恢复后自动变回空提示。

#### 验证矩阵（代理按路径注入 500，真实后端）

| 注入失败的接口 | 期望 | 实测 |
|---|---|---|
| `/edge/v1/status` → 系统页 | 来源表 4 行 + Edge 报错 | ✅ |
| `/edge/v1/status` → 集群健康 | 表格仍在 + 横幅 | ✅ |
| `/channels/v1` → 路由 | 路由 2 行 + 下拉提示 | ✅ |
| `/policies/v1/quality/noise` → 质量 | 日滚存 4 行 + 降噪块报错 | ✅ |
| `/policies/v1/routes` → 策略版本 | 下拉显示"列表不可用" | ✅（恢复后回到空提示） |
| `/alerts/v1/:id/transitions` → 告警详情 | 告警本体正常 + 时间线报错 | ✅ |
| `/sources/v1` → 系统页 | 来源块报错 + Edge 卡仍在 | ✅ |
| `/sources/v1` → 集群健康 | **整页显式报错**（无替代内容） | ✅ |

全程控制台 JS 异常 **0**。

> 教训：降级的边界是"有没有替代内容"。有替代内容的块降级并说明原因；没有替代内容的关键块必须
> **显式失败**——不能为了"页面好看"把它悄悄吞掉。两种错误同样是错的：一处坏就整页空白，和
> 一处坏却装作一切正常。


### 22) 三个外部监控源的接入现状（2026-12-10）

| 源 | 位置 | 状态 | 说明 |
|---|---|---|---|
| Prometheus | 43 `monitoring` | **已接入（在跑）** | Alertmanager 的 `alert-platform` receiver `continue: true`，平台库里现有 6 个命名空间的活跃告警：cluster 50、fuxi 9、monitoring 5、rainbow-bridge 2、**kylin-insights 2**、default 1 |
| DeepFlow | 43 `deepflow` | **平台侧就绪，DeepFlow 侧未产生事件** | 已建来源 `k3s43-deepflow`（v7.1，cluster k3s43），用 `deepflow.bridge.v1` 真实载荷打通：202 + 入库 `firing` + 通知 outbox `sent` |
| Kylin Insights | 106 环境 | **平台侧就绪，106 不可达** | 已建来源 `kylin-insights-106`（cluster kylin106），用 Alertmanager 格式真实载荷打通：202 + 入库。但 106 从本机与 43 集群**双向不可达** |

#### 两个卡点（需要环境侧配合，不是平台问题）

**DeepFlow 侧**：CE v7.1 有 45 条告警策略，但 `alarm_event` / `alarm_event_state` 都是 **0 行**——从未产生过事件；
且 `alarm_policy` 表里没有任何 webhook/通知目标列，CE 的元数据库不保存投递配置。所以「DeepFlow → 平台」
缺的不是平台端点，而是 DeepFlow 自己的**告警产生 + 投递**。可行路径二选一：
1. 迁出桥接：在 43 起一个 CronJob 轮询 DeepFlow 的告警 API（或 `alarm_event`），按 `deepflow.bridge.v1`
   POST 到 `/ingest/external/deepflow/v7_2/events`；
2. 若你们有 DeepFlow EE 或新版 CE 支持 webhook 投递，直接在 DeepFlow 界面配置到同一端点。

**Kylin 106 侧**：本机与 43 集群对 10.60.226.106 的 22/80/443/3000/6443/9090/9093 等端口全部 filtered
（同网段 43/.44 的 22 是通的，排除了路径问题）。要么放开 106 → 43 的网络，要么由 106 侧自己配置
推送：`POST http://10.60.226.43:30707/ingest/external/alertmanager/v1/events`，头 `Authorization: Bearer <kylin.insights-106 凭据>`。

> 两份来源凭据（`aps_` 开头）落在 `.dev/integration/{deepflow,kylin}.cred`，权限 0600、目录已被 `.gitignore`
> 覆盖，不进仓库。来源 ID：`k3s43-deepflow` / `kylin-insights-106`（以库中 `alert_sources` 为准）。
>
> 探针数据（`DeepFlowIntegrationProbe` / `KylinInsightsIntegrationProbe`）验证后已按外键顺序清理，
> `outbox_orphan / trans_orphan` 均为 0。


### 20) 审计 / 通知记录大列表虚拟滚动（2026-12-09）

审计最多拉 500 条、通知记录最多 200 条，原来每条都进 DOM。按当前上限未必卡，
但成本随服务端上限线性增长，上限一调就暴露。

实现是**测量型窗口化**：只渲染视口附近的若干行，上下各放一条占位行撑起滚动范围，
滚动时按实测行高重算窗口。行高必须实测——审计的「详情」列是 `pre-wrap` 的 JSON，
行高天然不等，任何固定行高假设都会漂移。

#### 踩到的坑：CSP 把内联 style 属性也拦了

第一版占位行用 `<td style="height:7480px">`，实测高度是 **16px**；换成单元格内
`<div style="height:1006px">`，实测仍是 **0px**。逐层量下来：

| 元素 | 声明 | 实测 |
|---|---|---|
| `td` | `style="padding:0;border:0"` | computed `padding-top: 8px` |
| `div` | `style="height:1006px"` | computed `height: 0px` |

属性明明在 DOM 里，就是不生效——因为 CSP 是 `style-src 'self'`，**内联 style 属性
和 `<style>` 元素一样会被丢弃**，只是不报错。这和第 17 节那个内联脚本是同一族问题。

CSSOM 写入不受限（`el.style.height = ...`），所以占位行改成用 DOM 构建、高度用
`element.style` 设置；其余布局改为 class。

顺带修掉三处被同一个原因静默压掉的可见问题：

| 位置 | 原意图 | 实际表现 |
|---|---|---|
| 首页 KPI 卡 | `grid-template-columns: repeat(auto-fit,…)` 多列 | 竖着排一行一个 |
| 通知记录「消息」列 | `nowrap + ellipsis` 单行截断 | 换行成 3 行、行高翻倍 |
| 活跃告警分布条 | 按数量给宽度 | 宽度 0，看不见条 |

#### 验证（本地代理 + 真实后端，200 条）

| 项目 | 结果 |
|---|---|
| 渲染行数 | **19 / 200**（DOM 节点总数约 300） |
| `scrollHeight` | 15535px（≈ 200 × 77px 实测行高） |
| 滚到底部最后一行 | `2026-12-09T01:45:33Z` |
| 接口返回的第 200 条 | `2026-12-09T01:45:33Z` → **一致** |
| 滚到中段 | 渲染 25 行，时间戳连续（05:05 → 04:49） |


#### 收尾：把剩余内联 style 全部清掉

上一轮遗留的 21 处（筛选框宽度、骨架 `display:block`、复选标签方向、图例色块、
`float:right`、`noscript` 内边距）已全部改为 class，`app.js` + `index.html` 里现在
**零内联 style 属性**（只剩注释里一处示例）。新增类：`fld-80/90/110/120/140/160`、
`fld-min-240`、`fld-max-320`、`check-inline`、`sk-block`、`kpi-inline`、
`btn-right`、`swatch`、`noscript-note`。

两类需要特殊处理：

| 情况 | 做法 |
|---|---|
| 图例色块（颜色来自运行时 `cssVar()`） | 颜色走 `data-color` 属性，插入后用 CSSOM 写 `el.style.background`——CSP 允许 CSSOM，只拦内联属性 |
| 复选标签方向 | `form.inline label`（0-1-2）压过 `.check-inline`（0-1-0），须写成 `form.inline label.check-inline` 才生效 |

验证（本地代理同时覆盖 `app.js` 与 `style.css`，后端仍是真实服务）：`fld-140`→140px、
`fld-160`→160px、`fld-80`→80px、`check-inline`→`flex-direction: row`、
图例色块 `data-color #2563eb` → computed `rgb(37, 99, 235)`、`btn-right`→`float: right`、
`kpi-inline`→20px、`fld-min-240`→`min-width: 240px`。




### 23) 为什么两个上游一条告警都不产生（2026-12-10 诊断）

结论：**不是配置问题，也不是阈值没被踩到，是这两个上游根本没有告警评估引擎。**
两边库里那些「策略」是安装时写进去的出厂默认值，从来没有人配过一条，也从来没有一个进程
按 `monitoring_frequency` 去评估它们。

#### 证据

| 观察点 | 43 DeepFlow（`deepflow-ce/deepflow-server:v7.1`） | 106 Kylin Insights（schema `v6.6.3.4`） |
|---|---|---|
| 策略数量 | 45 条，`state=1` | 40 条，`state=1` |
| 策略创建时间 | **全部等于 `2026-07-08 09:51:17`**（同一秒） | **全部落在 `2026-09-24 15:28:05` ~ `15:29:17`**（安装期 72 秒内） |
| 策略名称 | 采集器失联 / 采集器异常 / 采集器 CPU 超限 …（出厂模板） | 逐字一致 |
| 策略同步到 CH | 正常：`flow_tag.alarm_policy_map` = **45** 行，日志每分钟 `[tagrecorder] ch_alarm_policy.go:41 generate data for ch_alarm_policy` | 同样每分钟 `[tagrecorder] ch_alarm_policy.go:38` |
| 事件表 | `event.alert_event` = 0、`event.alert_record` = 0、MySQL `alarm_event` / `alarm_event_state` = 0 | `event.alert_event` = 0、`insights.alarm_event` = 0、`sys_event_alarm` = 0 |
| 评估日志 | 155 天日志中 `alarm` 命中 27 行，**全是 tagrecorder 的策略同步**，无一行评估 | `server` 只有策略同步；`server-querier` 只有前端在数条数（`SELECT COUNT(1) FROM event.alert_event`） |
| 通知目标 | CE 元数据不保存投递配置 | `alarm_endpoint` = 0（连通知渠道都没配） |
| 独立告警组件 | `kubectl get deploy,sts` 里没有任何 alarm 组件 | 同样没有 |

#### 源码级确认（CE 不是「开关没打开」，是没有这段代码）

`deepflowio/deepflow` 在 `v7.1` 标签下逐目录核对：

| 目录 | 内容 | 有无告警评估 |
|---|---|---|
| `server/cmd` | 只有一个 `server` | 没有独立告警二进制 |
| `server/controller` | cloud / manager / monitor / recorder / report / statsd / tagrecorder / trisolaris … | 无 alarm 包 |
| `server/querier` | engine / parse / profile / router / service / tempo … | 无 alarm 包 |
| `server/ingester` | event（event/decoder/dbwriter）/ flow_* / prometheus … | 只处理 system event 与 alert 的查询 schema |
| `server/controller/monitor` | analyzer / vtap / license（`pseudo_license.go` 是 Apache 许可证文本，**不是功能授权**） | 无告警评估 |

**更正**：`alert_event` 其实有写入方——ingester 的 `server/ingester/event/dbwriter/alert_event_writer.go`
（配 `decoder/decoder.go` 的 `handleAlertEvent`）会解 gRPC 上的 `alert_event.AlertEvent` 并落库，
`GetAlarmEventMetrics()` 也提供了查询口径。缺的是**生产方**：没有任何组件按策略阈值算出事件。
告警管理本身是 EE 能力，CE 只保留了「消费 + 查询」这一段。
Kylin Insights 是同一套 CE 谱系的衍生版（同 schema 版本、同种子策略、同 `ch_alarm_policy` 同步行为、
同 `server` + `server-querier` 拆分），行为一致：前端有告警页面，`server` 侧没有评估活动。

#### 反证：不是「阈值一直没踩到」

「采集器失联」策略一直启用，而 155 天里三个 agent 有明确重启记录（worker01 8 次 / 最近 7d21h，
worker02 9 次 / 最近 39d，master01 2d8h 前重建）。若评估在跑，这条至少要出过一批事件和评估点；
实际 `alert_event` 与 `alert_record` 都是 0。

#### 三条可选路径

1. **PromQL 桥（不动上游版本，最快）**：两端 `server` 都暴露 PromQL 兼容查询，实测
   `GET /prom/api/v1/query_range` → **200**（43：`10.60.226.43:32262`；106：`server` ClusterIP:20416）。
   43 侧可把阈值规则交给 Prometheus / Alertmanager（AM 已接平台）；106 侧因 43→106 不通，
   桥必须跑在 106 上，按 Alertmanager 格式推 `POST http://10.60.226.43:30707/ingest/external/alertmanager/v1/events`。
2. **换 EE / 找厂商要评估服务**：DeepFlow EE 才有告警管理；Kylin 需厂商确认是否提供评估组件。
3. **维持平台侧就绪**：来源、凭据、摄入通路都已验证，上游一旦能推就立刻可见。

#### 校正第 22 节的两处说法

- 「106」实际是 **`10.44.56.106`**（Kylin V10，hostname `master`；kylin agent 的 `controller-ips: 10.44.56.103/104/105/106`）。
  `10.60.226.106` 全域不可达。从本机可达（SSH），从 43 集群不可达；反向 106 → `10.60.226.43:30707` = 200，
  所以桥 / 推送只能部署在 106 侧。
- 上一节把「45 条策略」当成用户配置，实际是出厂种子；卡点不是「缺投递配置」，而是**缺评估**。
