# rpi-k3s ap-dev 升级验证：v0.7.0 / REVISION 14 / schema 23（2026-12-08）

## 升级步骤（节点导入法，runbook docs/12 §无集群内 registry 时的镜像交付）

1. 本机构建 arm64 镜像（M1 原生）：`docker buildx build --platform linux/arm64
   -t docker.io/library/alert-platform:0.7.0 --load .` → `docker save` 34MB tar。
2. 导入 pod（本轮起固化为 **`deploy/rpi-k3s/image-import.yaml`**：busybox + hostPID +
   privileged + hostPath /run/k3s/containerd + emptyDir /scratch，nodeName 钉 rpi4-011）
   → `kubectl cp` → `nsenter -t 1 -m ctr -n k8s.io images import`。
   节点核实：`docker.io/library/alert-platform:0.7.0`（linux/arm64， cri managed）✓。
3. `helm upgrade ap-dev ... --set image.tag=0.7.0 --wait` → **REVISION 14**，migrate Job
   Completed，日志输出 **schema version 23**（0017 决策台账 / 0018 修订台账 / 0019 质量日表
   / 0020 灰度门 / 0021 网络边 / 0022 索引 / 0023 规则表）。

## 升级后验证

- pods：api 1/1 Running（`alert-platform:0.7.0`）、edge 0→1/1 Running、migrate Complete。
- healthz / readyz = 200。
- 治理端点（新 API 全部走 IDL 路由）：未认证 401 ✓；播种 platform_admin token 后——
  `POST /policies/v1/network-relations` → `{"ingested":1}`（P12-002 生产接入端点在集群上
  端到端可用）；`GET /policies/v1/revisions?object_type=route&object_id=<新路由>` →
  create 修订（快照含 matchers/enabled）✓；`GET /policies/v1/validate` → 正确报出
  `missing_channel`（receiver 指向不存在渠道，linter 在真实行上工作）✓。

## 说明

- 集群无 Kafka → worker 禁用：规则引擎/升级扫描等 worker 任务不在此集群运行（规则评价需
  ALERT_PROMETHEUS_URL + Kafka，接入后启用）。
- 演示种子数据（1 条 route + 1 条拓扑边 + 验证 token）保留在 dev 库，便于后续控制台复核。
- 本机镜像 `0.7.0` 与 Release v0.7.0（tag 1864052）同源构建；集群 chart appVersion 字段
  仍为 0.3.0（helm 元数据未随版本线更新，见 DEVELOPMENT_LOG R49 后续项）。
