#!/usr/bin/env bash
set -euo pipefail

# Provision dual-node (Writer on NODE_A, Reader on NODE_B) RWX PVCs & Pods and run tests/fair_benchmark.sh
NS="${NS:-arcio-test}"
TEST_IMAGE="${TEST_IMAGE:-mir.blsc.cn/scclabs/arcio-test:dev}"
NODE_A="${NODE_A:-}"
NODE_B="${NODE_B:-}"
JUICEFS_SC="${JUICEFS_SC:-}"
INCLUDE_JFS_NVME="${INCLUDE_JFS_NVME:-0}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if [ -z "$NODE_A" ] || [ -z "$NODE_B" ]; then
  mapfile -t NODES < <(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  NODE_A="${NODE_A:-${NODES[0]}}"
  NODE_B="${NODE_B:-${NODES[1]}}"
fi
echo ">>> Fair Benchmark Nodes: WRITER=$NODE_A, READER=$NODE_B"

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-gpfs-pvc
spec:
  accessModes: [ReadWriteMany]
  storageClassName: shared-gpfs
  resources:
    requests:
      storage: 50Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-arcio-pvc
  annotations:
    arcio.io/trash-days: "0"
    arcio.io/cool-after: "disabled"
spec:
  accessModes: [ReadWriteMany]
  storageClassName: arcio-hybrid
  resources:
    requests:
      storage: 50Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-arcio-cold-pvc
  annotations:
    arcio.io/trash-days: "0"
    arcio.io/cool-after: "disabled"
spec:
  accessModes: [ReadWriteMany]
  storageClassName: arcio-hybrid
  resources:
    requests:
      storage: 50Gi
EOF

EXTRA_MOUNTS=""
EXTRA_VOLS=""
if [ -n "$JUICEFS_SC" ]; then
  cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-jfs-default-pvc
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${JUICEFS_SC}
  resources:
    requests:
      storage: 50Gi
EOF
  EXTRA_MOUNTS+=$'\n        - name: jfs-default\n          mountPath: /bench/jfs-default'
  EXTRA_VOLS+=$'\n    - name: jfs-default\n      persistentVolumeClaim:\n        claimName: bench-jfs-default-pvc'
fi

if [ "$INCLUDE_JFS_NVME" = "1" ] && [ -n "$JUICEFS_SC" ]; then
  cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-jfs-nvme-pvc
  labels:
    arcio-bench-cache: fair-nvme
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${JUICEFS_SC}
  resources:
    requests:
      storage: 50Gi
EOF
  EXTRA_MOUNTS+=$'\n        - name: jfs-nvme\n          mountPath: /bench/jfs-nvme'
  EXTRA_VOLS+=$'\n    - name: jfs-nvme\n      persistentVolumeClaim:\n        claimName: bench-jfs-nvme-pvc'
fi

for role_node in "bench-writer:$NODE_A" "bench-reader:$NODE_B"; do
  pod="${role_node%%:*}"
  node="${role_node#*:}"
  cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: ${pod}
spec:
  nodeName: ${node}
  containers:
    - name: bench
      image: ${TEST_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sleep", "7200"]
      resources:
        requests:
          cpu: "8"
          memory: "8Gi"
        limits:
          cpu: "16"
          memory: "16Gi"
      volumeMounts:
        - name: gpfs
          mountPath: /bench/gpfs
        - name: arcio
          mountPath: /bench/arcio
        - name: arcio-cold
          mountPath: /bench/arcio-cold${EXTRA_MOUNTS}
  volumes:
    - name: gpfs
      persistentVolumeClaim:
        claimName: bench-gpfs-pvc
    - name: arcio
      persistentVolumeClaim:
        claimName: bench-arcio-pvc
    - name: arcio-cold
      persistentVolumeClaim:
        claimName: bench-arcio-cold-pvc${EXTRA_VOLS}
EOF
done

kubectl -n "$NS" wait --for=condition=Ready pod/bench-writer pod/bench-reader --timeout=300s
NS="$NS" BENCH_ONLY="${BENCH_ONLY:-all}" bash "${SCRIPT_DIR}/fair_benchmark.sh"