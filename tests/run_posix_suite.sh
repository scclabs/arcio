#!/usr/bin/env bash
set -euo pipefail

NS="${NS:-arcio-test}"
SC="${SC:-arcio-hybrid}"
TEST_IMAGE="${TEST_IMAGE:-mir.blsc.cn/scclabs/arcio-test:dev}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

echo ">>> Provisioning POSIX test PVC + Pod in namespace $NS..."
cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: posix-pvc
  annotations:
    arcio.io/trash-days: "0"
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${SC}
  resources:
    requests:
      storage: 10Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: posix-runner
spec:
  ${NODE_NAME:+nodeName: ${NODE_NAME}}
  containers:
    - name: runner
      image: ${TEST_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sleep", "3600"]
      securityContext:
        runAsUser: 0
        capabilities:
          add: ["CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "SETGID", "SETUID", "SYS_ADMIN"]
      volumeMounts:
        - name: arcio
          mountPath: /mnt/arcio
  volumes:
    - name: arcio
      persistentVolumeClaim:
        claimName: posix-pvc
EOF

kubectl -n "$NS" wait --for=condition=Ready pod/posix-runner --timeout=360s
kubectl -n "$NS" cp "${SCRIPT_DIR}/posix_edge_cases.py" posix-runner:/tmp/posix_edge_cases.py

echo ""
echo "================================================================"
echo " [Part A] Extended POSIX Edge-Case Test Suite"
echo "================================================================"
kubectl -n "$NS" exec posix-runner -- python3 /tmp/posix_edge_cases.py /mnt/arcio

echo ""
echo "================================================================"
echo " [Part B] Upstream pjdfstest POSIX Compliance Suite"
echo "================================================================"
kubectl -n "$NS" exec posix-runner -- bash -c '
set -euo pipefail
mkdir -p /mnt/arcio/pjd_work
rm -rf /mnt/arcio/pjd_work/*
cd /mnt/arcio/pjd_work
cat > /opt/pjdfstest/tests/conf <<CONF
os="Linux"
fs="ext4"
GREP="grep"
CONF
prove -rv /opt/pjdfstest/tests/chmod \
          /opt/pjdfstest/tests/chown \
          /opt/pjdfstest/tests/ftruncate \
          /opt/pjdfstest/tests/link \
          /opt/pjdfstest/tests/mkdir \
          /opt/pjdfstest/tests/mkfifo \
          /opt/pjdfstest/tests/open \
          /opt/pjdfstest/tests/rename \
          /opt/pjdfstest/tests/rmdir \
          /opt/pjdfstest/tests/symlink \
          /opt/pjdfstest/tests/truncate \
          /opt/pjdfstest/tests/unlink \
          /opt/pjdfstest/tests/utimensat
'
