# P11 镜像升级集群验收（rpi-k3s ap-dev，REVISION 13，2026-11-29）

## 升级内容

- **REVISION 12 → 13**，镜像 `alert-platform:0.6.4-dev → 0.6.5-dev`（arm64，digest sha256:6e825674d4721a4929e9b1420829a9c0a25ba237d08ce4def4d2b2c92dfb4d5d）。
- 0.6.5-dev 携带 R31–R31e 全部改动：oekit BOM v0.7.18、ingest 限流 16 分片、Shedding opt-in、consumer 微批 commit、**producer.Ping 缓存谎言修复（readiness「先活后死」盲区）**、perf/drill 工具链。
- 交付方式：节点导入法（docs/12 §镜像交付）——buildx arm64 → docker save → 特权 import pod（rpi4-011）→ nsenter 宿主 ctr 导入 `k8s.io`；digest 与本地构建一致。
- 迁移：**无新增（止于 0016），schema 保持 16**。

## 验收结果（全部通过）

| 项 | 结果 |
|---|---|
| helm | `ap-dev` **REVISION 13 deployed**（--wait 通过） |
| pods | api/edge/migrate 均 `alert-platform:0.6.5-dev`，Running/Completed，**0 restarts**，rpi4-011 |
| migrate Job | Complete（4s），`schema_migrations` MAX = **16** |
| 探针 | `/healthz` 200、`/readyz` 200 |
| 安全头 | `X-Frame-Options: DENY`、`X-Content-Type-Options: nosniff` |
| 401 路由（无凭证） | `GET /metrics/v1/catalog` 401、`GET /history/v1/transitions` 401、`GET /channels/v1` 401、`POST /edge/v1/heartbeat` 401 |
| edge /metrics | `alert_platform_edge_wal_bytes 0`、`alert_platform_edge_wal_pending_records 0` |
| edge /version | `{"version":"0.6.5-dev"}`（ldflags 注入生效） |

## 备注

- **心跳 401 为 dev 既有常态**：dev values `edge.sources: []`（来源凭证后补），edge 以无凭证心跳到中心被 401 拒——非本轮回归，edge 进程存活、告警仅 WARN 日志（access log 可见 edge pod 10.44.3.65 的真实心跳流量）。
- 集群无 Kafka：`ALERT_KAFKA_READINESS=false`（设计如此），readiness 修复的 Kafka 路径由本地 `drill_kafka_outage.sh` 覆盖（PASS）。
- worker 仍 disabled（无 Kafka）；指标中心 503（无 Prometheus，fail-closed）。
- 验证方式：port-forward 18180（18080 被本机其他占用，R30 同坑）+ pod 内 wget。

## 复现命令

```bash
docker buildx build --platform linux/arm64 --build-arg VERSION=0.6.5-dev \
  -t docker.io/library/alert-platform:0.6.5-dev --load .
# 节点导入（import pod manifest 见本轮会话；busybox + hostPID + privileged + /run/k3s/hostPath）
helm upgrade ap-dev deploy/helm/alert-platform -n alert-platform \
  -f deploy/helm/environments/values-dev.yaml --wait --timeout 5m
```
