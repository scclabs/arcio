#!/usr/bin/env bash
set -euo pipefail

NS="${NS:-arcio-test}"
TEST_IMAGE="${TEST_IMAGE:-mir.blsc.cn/scclabs/arcio-test:dev}"
JUICEFS_SC="${JUICEFS_SC:-}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

echo ">>> Provisioning Pure GPFS + ArcIO Hybrid${JUICEFS_SC:+ + JuiceFS (${JUICEFS_SC})} PVCs and co-located benchmark Pod..."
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
    arcio.io/cool-after: "72h"
spec:
  accessModes: [ReadWriteMany]
  storageClassName: arcio-hybrid
  resources:
    requests:
      storage: 50Gi
EOF

JUICE_MOUNT=""
JUICE_VOL=""
JUICE_ARG=""
if [ -n "$JUICEFS_SC" ]; then
  cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-juicefs-pvc
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${JUICEFS_SC}
  resources:
    requests:
      storage: 50Gi
EOF
  JUICE_MOUNT=$'\n        - name: juicefs\n          mountPath: /bench/juicefs'
  JUICE_VOL=$'\n    - name: juicefs\n      persistentVolumeClaim:\n        claimName: bench-juicefs-pvc'
  JUICE_ARG="/bench/juicefs"
fi

cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: bench-runner
spec:
  ${NODE_NAME:+nodeName: ${NODE_NAME}}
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
          mountPath: /bench/arcio${JUICE_MOUNT}
  volumes:
    - name: gpfs
      persistentVolumeClaim:
        claimName: bench-gpfs-pvc
    - name: arcio
      persistentVolumeClaim:
        claimName: bench-arcio-pvc${JUICE_VOL}
EOF

kubectl -n "$NS" wait --for=condition=Ready pod/bench-runner --timeout=360s
BENCH_NODE=$(kubectl -n "$NS" get pod bench-runner -o jsonpath='{.spec.nodeName}')
echo "Benchmark pod running on node: $BENCH_NODE"

kubectl -n "$NS" cp "${SCRIPT_DIR}/perf_benchmark.sh" bench-runner:/tmp/perf_benchmark.sh
kubectl -n "$NS" exec bench-runner -- bash /tmp/perf_benchmark.sh /bench/gpfs /bench/arcio ${JUICE_ARG}
