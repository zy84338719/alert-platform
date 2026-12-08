#!/usr/bin/env bash
# 把本机镜像离线灌入 43 集群（k3s43）每个节点的 containerd。
# 通道：docker save | gzip -> kubectl cp 进特权导入 Pod -> 节点内 k3s ctr images import。
# 节点无出网、无镜像仓库，因此 imagePullPolicy 必须为 Never，基础镜像只能从节点已有镜像里挑。
set -euo pipefail
CTX="${CTX:-k3s43}"
NS="${NS:-alert-platform}"
IMG="${IMG:-alert-platform:latest}"
NODES=(ubuntu-2404-k3s-master01 ubuntu-2404-k3s-worker01 ubuntu-2404-k3s-worker02)
# 导入 Pod 的基础镜像候选（需带 sh + tar）：按节点上实际存在的镜像挑选。
CANDIDATES=(
  "${BASE_IMG:-docker.io/library/postgres:16-alpine}"
  "docker.io/library/postgres:18-alpine"
  "docker.io/library/postgres:16-alpine"
  "docker.m.daocloud.io/apache/kafka:3.9.0"
  "registry.k8s.io/ingress-nginx/controller:v1.15.1"
)
k() { kubectl --context "$CTX" -n "$NS" "$@"; }

mkdir -p /tmp/alert-img
ID="$(docker image inspect "$IMG" --format '{{.Id}}' | tr -d ':' | cut -c1-12)"
TGZ="/tmp/alert-img/$(echo "$IMG" | tr '/:' '__')_${ID}.tar.gz"
if [ ! -f "$TGZ" ]; then
  echo "==> 导出 $IMG (id=$ID)"
  docker save "$IMG" | gzip -1 > "$TGZ"
fi
ls -lh "$TGZ"

for node in "${NODES[@]}"; do
  pod="img-import-$node"
  echo "==> [$node] 起导入 Pod"
  k delete pod "$pod" --ignore-not-found --wait=true >/dev/null 2>&1 || true
  ok=""
  for cand in "${CANDIDATES[@]}"; do
    cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: { name: $pod, namespace: $NS }
spec:
  restartPolicy: Never
  nodeName: $node
  containers:
    - name: importer
      image: $cand
      imagePullPolicy: Never
      command: ["sh","-c","sleep 3600"]
      securityContext: { privileged: true }
      volumeMounts:
        - { name: containerd, mountPath: /run/k3s/containerd }
        - { name: k3sbin, mountPath: /usr/local/bin/k3s, readOnly: true }
        - { name: imagetmp, mountPath: /tmp/imgs }
  volumes:
    - { name: containerd, hostPath: { path: /run/k3s/containerd, type: Directory } }
    - { name: k3sbin, hostPath: { path: /usr/local/bin/k3s, type: File } }
    - { name: imagetmp, emptyDir: {} }
YAML
    if k wait --for=condition=Ready "pod/$pod" --timeout=60s >/dev/null 2>&1; then ok="$cand"; echo "    基础镜像：$cand"; break; fi
    echo "    基础镜像不可用（多为已被 containerd GC）：$cand"
    k delete pod "$pod" --wait=true >/dev/null 2>&1 || true
  done
  [ -n "$ok" ] || { echo "!! $node 找不到可用导入基础镜像" >&2; exit 1; }
  echo "==> [$node] 传输并导入"
  k cp "$TGZ" "$pod:/tmp/imgs/img.tar.gz" >/dev/null
  k exec "$pod" -- /usr/local/bin/k3s ctr images import /tmp/imgs/img.tar.gz
  echo "==> [$node] 核对"
  k exec "$pod" -- /usr/local/bin/k3s ctr images ls -q | grep -E 'alert-platform' || echo "!! 未找到 alert-platform"
  k delete pod "$pod" --wait=false >/dev/null
done
echo "全部节点导入完成：$IMG"
