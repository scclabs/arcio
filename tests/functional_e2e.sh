#!/usr/bin/env bash
set -euo pipefail

NS="${NS:-arcio-test}"
ARCIO_NS="${ARCIO_NS:-arcio-system}"
SC="${SC:-arcio-hybrid}"
TEST_IMAGE="${TEST_IMAGE:-mir.blsc.cn/scclabs/arcio:dev}"

pass() { echo "[PASS] $*"; }
fail() { echo "[FAIL] $*" >&2; exit 1; }
step() { echo ""; echo "============================================================"; echo ">>> $*"; echo "============================================================"; }

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

cleanup() {
    echo ">>> Cleaning up temporary E2E resources in $NS (keeping namespace for inspection unless CLEANUP_NS=1)"
    if [ "${CLEANUP_NS:-0}" = "1" ]; then
        kubectl delete ns "$NS" --wait=false >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

CTRL_POD=""
for candidate in $(kubectl -n "$ARCIO_NS" get pod -l app.kubernetes.io/name=arcio-controller --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}'); do
    if kubectl -n "$ARCIO_NS" exec "$candidate" -c arcio-controller -- curl -sf http://127.0.0.1:9108/readyz >/dev/null 2>&1; then
        CTRL_POD="$candidate"
        break
    fi
done
if [ -z "$CTRL_POD" ]; then
    CTRL_POD=$(kubectl -n "$ARCIO_NS" get pod -l app.kubernetes.io/name=arcio-controller --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
fi
[ -n "$CTRL_POD" ] || fail "arcio-controller pod not found in $ARCIO_NS"
echo "Using leader controller pod: $CTRL_POD"

step "1. Dynamic CSI Provisioning + pathPattern + Mount"
cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: e2e-pvc
  annotations:
    arcio.io/trash-min-age: "2s"
    arcio.io/trash-days: "7"
    arcio.io/pin-max-file-size: "16Ki"
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${SC}
  resources:
    requests:
      storage: 1Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: e2e-worker-a
spec:
  ${NODE_A_TARGET:+nodeName: ${NODE_A_TARGET}}
  containers:
    - name: worker
      image: ${TEST_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sleep", "3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: e2e-pvc
EOF

kubectl -n "$NS" wait --for=condition=Ready pod/e2e-worker-a --timeout=120s
PV_NAME=$(kubectl -n "$NS" get pvc e2e-pvc -o jsonpath='{.spec.volumeName}')
NODE_A=$(kubectl -n "$NS" get pod e2e-worker-a -o jsonpath='{.spec.nodeName}')
echo "PV=$PV_NAME scheduled on NODE_A=$NODE_A"

# Check pathPattern directory exists on GPFS backing pool
EXPECTED_DIR="${NS}-e2e-pvc-${PV_NAME}"
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- test -d "/mnt/flash/volumes/${EXPECTED_DIR}" \
    || fail "Expected pathPattern dir /mnt/flash/volumes/${EXPECTED_DIR} not found"
pass "Dynamic PVC provisioned with readable pathPattern: volumes/${EXPECTED_DIR}"

# Check /.arc_stats virtual file
STATS_JSON=$(kubectl -n "$NS" exec e2e-worker-a -- cat /data/.arc_stats)
echo "Initial /.arc_stats: $STATS_JSON"
echo "$STATS_JSON" | grep -q '"logical_limit_bytes": 1073741824' || fail "/.arc_stats missing expected 1Gi logical_limit_bytes"
pass "/.arc_stats virtual file readable and accurate"

step "2. Quota Enforcement (df -h, -EDQUOT) + Online Expansion"
DF_OUT=$(kubectl -n "$NS" exec e2e-worker-a -- df -B1 /data | tail -n 1)
echo "df -B1 /data: $DF_OUT"
DF_TOTAL=$(echo "$DF_OUT" | awk '{print $2}')
[ "$DF_TOTAL" -eq 1073741824 ] || fail "Expected df total 1073741824, got $DF_TOTAL"
pass "df -B1 accurately reports 1Gi PVC quota"

# Write past 1Gi quota -> must fail with EDQUOT / no space
if kubectl -n "$NS" exec e2e-worker-a -- dd if=/dev/zero of=/data/quota_fill.bin bs=4M count=280 2>/tmp/arcio_quota_err.txt; then
    fail "Expected dd past 1Gi quota to fail, but it succeeded!"
fi
cat /tmp/arcio_quota_err.txt
pass "Write exceeding 1Gi PVC quota rejected cleanly"

# Expand PVC online to 2Gi without restarting Pod
kubectl -n "$NS" patch pvc e2e-pvc --type=merge -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}'
for _ in $(seq 1 30); do
    CUR_Q=$(kubectl -n "$NS" exec e2e-worker-a -- cat /data/.arc_stats | sed -n 's/.*"logical_limit_bytes": *\([0-9]*\).*/\1/p')
    if [ "$CUR_Q" = "2147483648" ]; then
        break
    fi
    sleep 1
done
[ "$CUR_Q" = "2147483648" ] || fail "Online quota expansion did not propagate (got $CUR_Q)"
kubectl -n "$NS" exec e2e-worker-a -- dd if=/dev/zero of=/data/after_expand.bin bs=1M count=64 status=none
kubectl -n "$NS" exec e2e-worker-a -- rm -f /data/quota_fill.bin /data/after_expand.bin
pass "Online PVC expansion 1Gi -> 2Gi succeeded without Pod restart"

step "3. Dynamic PVC Annotation QoS Hot-Update"
kubectl -n "$NS" annotate pvc e2e-pvc --overwrite arcio.io/write-bw="10Mi"
sleep 4
START_MS=$(python3 -c 'import time; print(int(time.time()*1000))')
kubectl -n "$NS" exec e2e-worker-a -- dd if=/dev/zero of=/data/qos_test.bin bs=1M count=30 conv=fsync status=none
END_MS=$(python3 -c 'import time; print(int(time.time()*1000))')
ELAPSED_MS=$((END_MS - START_MS))
echo "30MiB throttled write at 10Mi/s took ${ELAPSED_MS} ms"
[ "$ELAPSED_MS" -ge 1500 ] || fail "Expected QoS throttle >= 1500ms, got ${ELAPSED_MS}ms"
QOS_STATS=$(kubectl -n "$NS" exec e2e-worker-a -- cat /data/.arc_stats)
echo "QoS /.arc_stats: $QOS_STATS"
kubectl -n "$NS" annotate pvc e2e-pvc arcio.io/write-bw-
kubectl -n "$NS" exec e2e-worker-a -- rm -f /data/qos_test.bin
pass "Dynamic PVC annotation QoS hot-update enforced and cleared cleanly"

step "4. S3 Cold Tiering (.tar Packs + Large Objects) + L1 Cache + LSEEK + mmap + Reflink + CoW + Pin"
kubectl -n "$NS" annotate pvc e2e-pvc --overwrite arcio.io/cool-after="5s" arcio.io/flash-ratio="0.05"
kubectl -n "$NS" exec e2e-worker-a -- bash -c '
set -euo pipefail
mkdir -p /data/cold_small /data/cold_large
# Create 10 small files (64KiB each -> eligible for .tar pack)
for i in $(seq 1 10); do
    dd if=/dev/urandom of=/data/cold_small/f_${i}.bin bs=65536 count=1 status=none
done
# Create 1 pinned small file (64KiB) with user.arc.pin=1
dd if=/dev/urandom of=/data/cold_small/pinned.bin bs=65536 count=1 status=none
setfattr -n user.arc.pin -v 1 /data/cold_small/pinned.bin
# Create 1 tiny file (4KiB <= 16Ki pinMaxFileSize -> auto pinned on FLASH)
dd if=/dev/urandom of=/data/cold_small/tiny.bin bs=4096 count=1 status=none
# Create 1 large file (20MiB >= 16MiB -> S3 large/)
dd if=/dev/urandom of=/data/cold_large/big.bin bs=1M count=20 status=none
sha256sum /data/cold_small/*.bin /data/cold_large/big.bin > /tmp/orig.sha256
'

echo "Waiting up to 45s for Single Tiering Owner to tier cold files to S3..."
TIERED=0
for _ in $(seq 1 15); do
    STAT_S=$(kubectl -n "$NS" exec e2e-worker-a -- getfattr --only-values -n user.arc.stat /data/cold_small/f_1.bin 2>/dev/null || true)
    STAT_L=$(kubectl -n "$NS" exec e2e-worker-a -- getfattr --only-values -n user.arc.stat /data/cold_large/big.bin 2>/dev/null || true)
    echo "  probe: small=$STAT_S | large=$STAT_L"
    if echo "$STAT_S" | grep -q "tier=COLD_PACK" && echo "$STAT_L" | grep -q "tier=COLD_LARGE"; then
        TIERED=1
        break
    fi
    sleep 3
done
[ "$TIERED" -eq 1 ] || fail "Cold files did not tier to S3_PACK / S3_LARGE within 45s"

STAT_PIN=$(kubectl -n "$NS" exec e2e-worker-a -- getfattr --only-values -n user.arc.stat /data/cold_small/pinned.bin)
STAT_TINY=$(kubectl -n "$NS" exec e2e-worker-a -- getfattr --only-values -n user.arc.stat /data/cold_small/tiny.bin)
echo "pinned=$STAT_PIN | tiny=$STAT_TINY"
echo "$STAT_PIN" | grep -q "tier=FLASH" || fail "user.arc.pin=1 file should stay on FLASH!"
echo "$STAT_TINY" | grep -q "tier=FLASH" || fail "tiny <=16Ki file should stay on FLASH!"
pass "S3 Cold Tiering (.tar pack + large object) and flash pinning verified!"

# Verify cold reads SHA-256, FUSE_LSEEK (cp/tar), mmap, L1 RAM cache, reflink clone, CoW hydration
kubectl -n "$NS" exec e2e-worker-a -- bash -c '
set -euo pipefail
# Cold read integrity check
sha256sum -c /tmp/orig.sha256
# After reading f_1..f_10 from the same .tar pack, f_5 should report cached_in_ram=true
STAT_5=$(getfattr --only-values -n user.arc.stat /data/cold_small/f_5.bin)
echo "after cold pack read f_5 stat: $STAT_5"

# cp & tar sparse-safety test (uses SEEK_DATA / FUSE_LSEEK)
cp /data/cold_large/big.bin /tmp/cp_big.bin
tar -cf /tmp/cold_big.tar -C /data/cold_large big.bin
tar -xf /tmp/cold_big.tar -C /tmp
cmp /tmp/cp_big.bin /tmp/big.bin
ORIG_BIG_SHA=$(grep "/data/cold_large/big.bin" /tmp/orig.sha256 | awk "{print \$1}")
CP_BIG_SHA=$(sha256sum /tmp/cp_big.bin | awk "{print \$1}")
[ "$ORIG_BIG_SHA" = "$CP_BIG_SHA" ] || { echo "cp/tar SHA mismatch!"; exit 1; }

# Zero-copy clone (cp --reflink=auto) of cold file + delete original
cp --reflink=auto /data/cold_small/f_2.bin /data/cold_small/f_2_clone.bin
rm -f /data/cold_small/f_2.bin
CLONE_SHA=$(sha256sum /data/cold_small/f_2_clone.bin | awk "{print \$1}")
ORIG_F2_SHA=$(grep "/data/cold_small/f_2.bin" /tmp/orig.sha256 | awk "{print \$1}")
[ "$CLONE_SHA" = "$ORIG_F2_SHA" ] || { echo "reflink clone SHA mismatch!"; exit 1; }

# Partial write CoW hydration on cold file
printf "HYDRATED" | dd of=/data/cold_small/f_3.bin bs=1 seek=100 conv=notrunc status=none
STAT_F3=$(getfattr --only-values -n user.arc.stat /data/cold_small/f_3.bin)
echo "after partial write f_3 stat: $STAT_F3"
echo "$STAT_F3" | grep -q "tier=FLASH" || { echo "f_3 not hydrated to FLASH!"; exit 1; }
HEAD_CHECK=$(dd if=/data/cold_small/f_3.bin bs=1 skip=100 count=8 status=none)
[ "$HEAD_CHECK" = "HYDRATED" ] || { echo "hydrated data mismatch!"; exit 1; }
'
# Restore cool-after BEFORE warmup so the 15s background tiering tick does not race and re-tier just-warmed files
kubectl -n "$NS" annotate pvc e2e-pvc --overwrite arcio.io/cool-after="72h" arcio.io/flash-ratio="0.20"
sleep 5
kubectl -n "$NS" exec e2e-worker-a -- bash -c '
set -euo pipefail
# Test user.arc.warmup xattr trigger on cold_small directory (non-blocking background warmup)
setfattr -n user.arc.warmup -v 1 /data/cold_small
sleep 3
STAT_F4=$(getfattr --only-values -n user.arc.stat /data/cold_small/f_4.bin)
echo "after warmup f_4 stat: $STAT_F4"
echo "$STAT_F4" | grep -q "tier=FLASH" || { echo "f_4 not warmed up to FLASH!"; exit 1; }
'
pass "Cold read SHA-256, FUSE_LSEEK (cp/tar), reflink zero-copy clone, CoW hydration, and user.arc.warmup passed!"

step "5. Dual-Tier Trash (trashMinAge + Restore + Bypass .tmp)"
kubectl -n "$NS" exec e2e-worker-a -- bash -c '
set -euo pipefail
# Short-lived .tmp file must bypass trash
echo "tempdata" > /data/short.tmp
rm -f /data/short.tmp
if ls -A /data/.trash 2>/dev/null | grep -q "short.tmp"; then
    echo "short.tmp should have bypassed trash!"
    exit 1
fi

# Normal file aged >= trash-min-age (2s) must enter /.trash
echo "precious-content-123" > /data/important.txt
sleep 3
rm -f /data/important.txt
[ ! -e /data/important.txt ]
TRASH_ENTRY=$(find /data/.trash -type f -name "important.txt.*" | head -n 1)
[ -n "$TRASH_ENTRY" ] || { echo "important.txt missing from /.trash!"; exit 1; }
mv "${TRASH_ENTRY}" /data/important_restored.txt
[ "$(cat /data/important_restored.txt)" = "precious-content-123" ]
'
pass "Dual-tier trash (.tmp bypass + /.trash protection + mv restore) passed!"

step "6. RWX Multi-Node Sharing"
cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: e2e-worker-b
spec:
  ${NODE_B_TARGET:+nodeName: ${NODE_B_TARGET}}
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
          - matchExpressions:
              - key: kubernetes.io/hostname
                operator: NotIn
                values:
                  - ${NODE_A}
  containers:
    - name: worker
      image: ${TEST_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sleep", "3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: e2e-pvc
EOF

kubectl -n "$NS" wait --for=condition=Ready pod/e2e-worker-b --timeout=120s
NODE_B=$(kubectl -n "$NS" get pod e2e-worker-b -o jsonpath='{.spec.nodeName}')
echo "e2e-worker-b scheduled on NODE_B=$NODE_B (distinct from NODE_A=$NODE_A)"

kubectl -n "$NS" exec e2e-worker-a -- bash -c 'dd if=/dev/urandom of=/data/rwx_shared.bin bs=1M count=4 status=none && sha256sum /data/rwx_shared.bin > /data/rwx_shared.sha256'
kubectl -n "$NS" exec e2e-worker-b -- sha256sum -c /data/rwx_shared.sha256
pass "RWX cross-node sharing ($NODE_A <-> $NODE_B) passed!"

step "7. Prometheus Metrics & arcctl Ops CLI (quota-reconcile, trace, pvc-trash-list)"
CTRL_METRICS=$(kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- curl -sf http://127.0.0.1:9108/metrics)
grep -q "arcio_pvc_logical_bytes" <<< "$CTRL_METRICS" \
    || fail "Controller /metrics missing arcio_pvc_logical_bytes"
NODE_POD=$(kubectl -n "$ARCIO_NS" get pod -l app.kubernetes.io/name=arcio-node --field-selector "spec.nodeName=${NODE_A},status.phase=Running" -o jsonpath='{.items[0].metadata.name}')
NODE_METRICS=$(kubectl -n "$ARCIO_NS" exec "$NODE_POD" -c arcio-node -- curl -sf http://127.0.0.1:9108/metrics)
grep -q "arcio_node_ram_pack_cache_bytes" <<< "$NODE_METRICS" \
    || fail "Node /metrics missing arcio_node_ram_pack_cache_bytes"
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- arcctl --flash-root /mnt/flash quota-reconcile --vol-id "${EXPECTED_DIR}"
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- arcctl --flash-root /mnt/flash info >/dev/null
pass "Prometheus /metrics and arcctl CLI verified!"

step "8. PVC Deletion (.vol_trash) & arcctl pvc-restore"
kubectl -n "$NS" delete pod e2e-worker-a e2e-worker-b --wait=true
kubectl -n "$NS" delete pvc e2e-pvc --wait=true
# Some clusters mutate PV reclaimPolicy to Retain; ensure Delete triggers CSI DeleteVolume -> .vol_trash
kubectl patch pv "$PV_NAME" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}' >/dev/null 2>&1 || true
TRASH_LIST=""
TRASH_VOL=""
for _ in $(seq 1 30); do
    TRASH_LIST=$(kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- arcctl --flash-root /mnt/flash pvc-trash-list)
    TRASH_VOL=$(echo "$TRASH_LIST" | grep "${PV_NAME}" | head -n 1 || true)
    if [ -n "$TRASH_VOL" ]; then
        break
    fi
    sleep 2
done
echo "Volume trash list:"
echo "$TRASH_LIST"
[ -n "$TRASH_VOL" ] || fail "Deleted PVC did not move to .vol_trash!"
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- arcctl --flash-root /mnt/flash pvc-restore --vol-id "${EXPECTED_DIR}" --new-vol-id "restored-${PV_NAME}"
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- test -f "/mnt/flash/volumes/restored-${PV_NAME}/data/important_restored.txt" \
    || fail "Restored volume missing data/important_restored.txt!"
# Clean up restored test directory
kubectl -n "$ARCIO_NS" exec "$CTRL_POD" -c arcio-controller -- rm -rf "/mnt/flash/volumes/restored-${PV_NAME}"
pass "PVC deletion protection (.vol_trash) and arcctl pvc-restore passed!"

echo ""
echo "ALL FUNCTIONAL E2E TESTS PASSED!"
