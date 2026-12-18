#!/usr/bin/env bash
set -euo pipefail

# Fair Cross-Node Storage Benchmark Suite (Pure GPFS vs ArcIO Hot/Cold vs JuiceFS Default & NVMe+open-cache)
# Eliminates single-node --invalidate=1 GPFS bias, O_DIRECT semantic mismatch, and <buffer-size write bias.
#
# Prerequisites:
#   Namespace $NS with two Pods running on DISTINCT nodes (`bench-writer` on Node A, `bench-reader` on Node B),
#   both mounting the same RWX PVCs at:
#     /bench/gpfs           (Pure GPFS)
#     /bench/arcio          (ArcIO Hot)
#     /bench/arcio-cold     (ArcIO Cold S3-tiered PVC, optional)
#     /bench/jfs-default    (JuiceFS cache-size=0, optional)
#     /bench/jfs-nvme       (JuiceFS NVMe SSD cache + open-cache=1, optional)

NS="${NS:-arcio-test}"
WRITER="${WRITER:-bench-writer}"
READER="${READER:-bench-reader}"

# Build ordered list of (label|mount_path) present in both pods
TARGETS=()
for entry in \
  "Pure GPFS|/bench/gpfs" \
  "ArcIO (Hot)|/bench/arcio" \
  "JuiceFS (cache=0)|/bench/jfs-default" \
  "JuiceFS+NVMe+open1|/bench/jfs-nvme"; do
  path="${entry#*|}"
  if kubectl -n "$NS" exec "$WRITER" -- test -d "$path" 2>/dev/null && \
     kubectl -n "$NS" exec "$READER" -- test -d "$path" 2>/dev/null; then
    TARGETS+=("$entry")
  fi
done

HAS_ARCIO_COLD=0
if kubectl -n "$NS" exec "$WRITER" -- test -d /bench/arcio-cold 2>/dev/null && \
   kubectl -n "$NS" exec "$READER" -- test -d /bench/arcio-cold 2>/dev/null; then
  HAS_ARCIO_COLD=1
fi

NODE_A=$(kubectl -n "$NS" get pod "$WRITER" -o jsonpath='{.spec.nodeName}')
NODE_B=$(kubectl -n "$NS" get pod "$READER" -o jsonpath='{.spec.nodeName}')

echo "=========================================================================================================="
echo " Fair Cross-Node Storage Benchmark Suite (P99 Latency + Buffer-Penetrating Write + True Cold/Warm Read)"
echo " Writer Pod : $WRITER on $NODE_A"
echo " Reader Pod : $READER on $NODE_B"
echo " Targets    : ${#TARGETS[@]} (+ ArcIO Cold S3 Tier=${HAS_ARCIO_COLD})"
echo "=========================================================================================================="

# Helper: run fio on a given pod & dir, printing bw, IOPS, clat avg & p99, plus wall-clock MiB/s
run_fio_json() {
  local pod="$1"
  local label="$2"
  local dir="$3"
  local cleanup="$4"
  shift 4
  kubectl -n "$NS" exec -i "$pod" -- python3 - "$label" "$dir" "$cleanup" "$@" <<'PY'
import json, os, shutil, subprocess, sys, time

label, base_dir, cleanup = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
fio_args = sys.argv[4:]
run_dir = os.path.join(base_dir, "fair_fio")
os.makedirs(run_dir, exist_ok=True)

cmd = ["fio", f"--directory={run_dir}", "--output-format=json", "--group_reporting"] + fio_args
t0 = time.perf_counter()
proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
wall = time.perf_counter() - t0

if proc.returncode != 0:
    err = (proc.stderr or proc.stdout).strip().splitlines()[:2]
    print(f"  {label:<22} | ERROR: {' '.join(err)}")
else:
    raw = proc.stdout
    idx = raw.find("{")
    data = json.loads(raw[idx:])
    j = data["jobs"][0]
    r, w = j["read"], j["write"]
    r_mb = r["bw_bytes"] / (1024 * 1024)
    w_mb = w["bw_bytes"] / (1024 * 1024)
    r_iops, w_iops = r["iops"], w["iops"]
    r_avg = r["clat_ns"]["mean"] / 1000.0
    r_p99 = r["clat_ns"].get("percentile", {}).get("99.000000", 0) / 1000.0
    w_avg = w["clat_ns"]["mean"] / 1000.0
    w_p99 = w["clat_ns"].get("percentile", {}).get("99.000000", 0) / 1000.0
    tot_bytes = r["io_bytes"] + w["io_bytes"]
    wall_mb = (tot_bytes / (1024 * 1024)) / max(wall, 1e-6)
    if r_iops > 0 and w_iops > 0:
        print(f"  {label:<22} | R: {r_mb:7.1f} MiB/s ({r_iops:7.0f} IOPS, avg {r_avg:6.0f}us, p99 {r_p99:7.0f}us) | W: {w_mb:7.1f} MiB/s ({w_iops:7.0f} IOPS, avg {w_avg:6.0f}us, p99 {w_p99:7.0f}us)")
    elif r_iops > 0:
        print(f"  {label:<22} | R: {r_mb:8.1f} MiB/s | {r_iops:9.0f} IOPS | clat avg: {r_avg:7.1f}us | p99: {r_p99:8.1f}us | wall: {wall:5.2f}s")
    else:
        print(f"  {label:<22} | W: {w_mb:8.1f} MiB/s | {w_iops:9.0f} IOPS | clat avg: {w_avg:7.1f}us | p99: {w_p99:8.1f}us | wall: {wall:5.2f}s (e2e {wall_mb:6.1f} MiB/s)")

if cleanup:
    shutil.rmtree(run_dir, ignore_errors=True)
PY
}

clean_dir() {
  local pod="$1"
  local dir="$2"
  kubectl -n "$NS" exec "$pod" -- rm -rf "$dir/fair_fio" "$dir/fair_dl" "$dir/fair_rwx"
}

echo ""
echo "[F1] Buffer-Penetrating Large Sequential Write (6 GiB > 3x JuiceFS 2GiB buffer, bs=1M, 1 stream, end_fsync=1)"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  run_fio_json "$WRITER" "$lbl" "$path" 1 --name=f1 --rw=write --bs=1M --size=6G --numjobs=1 --end_fsync=1
done

echo ""
echo "[F2] Buffer-Penetrating Multi-Stream Write (8 x 1 GiB = 8 GiB, bs=128K, 8 streams, end_fsync=1)"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  run_fio_json "$WRITER" "$lbl" "$path" 1 --name=f2 --rw=write --bs=128K --size=1G --numjobs=8 --end_fsync=1
done

echo ""
echo "[F3-A] Cross-Node Large Sequential Read (4 x 512MiB = 2 GiB, bs=1M, 4 streams): Node A writes -> Node B Epoch 1 (True Cold) & Epoch 2 (Warm)"
# Phase 1: Write on Node A
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  kubectl -n "$NS" exec "$WRITER" -- bash -c "mkdir -p '$path/fair_fio' && fio --directory='$path/fair_fio' --name=seq --rw=write --bs=1M --size=512M --numjobs=4 --end_fsync=1 --output-format=terse >/dev/null"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  clean_dir "$WRITER" /bench/arcio-cold
  kubectl -n "$NS" exec "$WRITER" -- bash -c "mkdir -p /bench/arcio-cold/fair_fio && fio --directory=/bench/arcio-cold/fair_fio --name=seq --rw=write --bs=1M --size=512M --numjobs=4 --end_fsync=1 --output-format=terse >/dev/null"
  echo "  Waiting for ArcIO Cold PVC large files (4 x 512MiB) to tier to S3 COLD_LARGE..."
  sleep 2
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="1s" --overwrite >/dev/null
  for _ in $(seq 1 45); do
    ST=$(kubectl -n "$NS" exec "$WRITER" -- getfattr --only-values -n user.arc.stat /bench/arcio-cold/fair_fio/seq.3.0 2>/dev/null || true)
    if echo "$ST" | grep -q "tier=COLD_LARGE"; then
      echo "  ArcIO Cold large files tiered! ($ST)"
      break
    fi
    sleep 2
  done
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="disabled" --overwrite >/dev/null
fi

echo "  --- Epoch 1: Node B First Read (100% Cold: zero page cache & zero local NVMe cache on Node B) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_fio_json "$READER" "$lbl" "$path" 0 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_fio_json "$READER" "ArcIO (Cold S3)" /bench/arcio-cold 0 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
fi

echo "  --- Epoch 2: Node B Warm Re-Read (same files, --invalidate=0) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_fio_json "$READER" "$lbl" "$path" 1 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_fio_json "$READER" "ArcIO (Cold S3)" /bench/arcio-cold 1 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
fi

echo ""
echo "[F3-B] Cross-Node 4KB Random Read (4 x 256MiB = 1 GiB): Node A writes -> Node B Epoch 1 (True Cold) & Epoch 2 (Warm)"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  kubectl -n "$NS" exec "$WRITER" -- bash -c "mkdir -p '$path/fair_fio' && fio --directory='$path/fair_fio' --name=rr --rw=write --bs=1M --size=256M --numjobs=4 --end_fsync=1 --output-format=terse >/dev/null"
done
echo "  --- Epoch 1: Node B Cold 4KB Random Read (single-pass uncached, 15s cap, --invalidate=0) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_fio_json "$READER" "$lbl" "$path" 0 --name=rr --rw=randread --bs=4K --size=256M --numjobs=4 --invalidate=0 --runtime=15
done
echo "  --- Epoch 2: Node B Warm 4KB Random Read (10s, --invalidate=0, after warm-up pass) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  # Pre-warm working set on Node B so Epoch 2 truly measures warm-cache steady state
  kubectl -n "$NS" exec "$READER" -- bash -c "cat '$path/fair_fio'/rr.*.0 >/dev/null"
  run_fio_json "$READER" "$lbl" "$path" 1 --name=rr --rw=randread --bs=4K --size=256M --numjobs=4 --invalidate=0 --time_based --runtime=10
done

echo ""
echo "[F4] Cross-Node AI DataLoader Small-File Read (2,000 x 64KiB = 125 MiB, 16 threads): Epoch 1 (Cold) vs Epoch 2 (Warm)"
run_dl_write() {
  local path="$1"
  kubectl -n "$NS" exec -i "$WRITER" -- python3 - "$path" <<'PY'
import os, shutil, sys
from concurrent.futures import ThreadPoolExecutor
d = os.path.join(sys.argv[1], "fair_dl")
shutil.rmtree(d, ignore_errors=True)
os.makedirs(d, exist_ok=True)
payload = os.urandom(65536)
def w(i):
    with open(os.path.join(d, f"s_{i:05d}.bin"), "wb") as f:
        f.write(payload)
        f.flush()
with ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(w, range(2000)))
PY
}

run_dl_read() {
  local label="$1"
  local path="$2"
  local epoch="$3"
  kubectl -n "$NS" exec -i "$READER" -- python3 - "$label" "$path" "$epoch" <<'PY'
import os, sys, time
from concurrent.futures import ThreadPoolExecutor
label, base, epoch = sys.argv[1], sys.argv[2], sys.argv[3]
d = os.path.join(base, "fair_dl")
def r(i):
    t0 = time.perf_counter()
    with open(os.path.join(d, f"s_{i:05d}.bin"), "rb") as f:
        data = f.read()
        assert len(data) == 65536
    return (time.perf_counter() - t0) * 1000.0
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=16) as ex:
    lats = list(ex.map(r, range(2000)))
dt = time.perf_counter() - t_all
lats.sort()
avg_ms = sum(lats) / len(lats)
p99_ms = lats[int(len(lats) * 0.99)]
mb_s = (2000 * 65536) / (1024 * 1024) / dt
print(f"  {label:<22} ({epoch}) | {2000/dt:7.0f} files/s | {mb_s:7.1f} MiB/s | avg: {avg_ms:6.2f}ms | p99: {p99_ms:7.2f}ms | wall: {dt:5.2f}s")
PY
}

for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_dl_write "$path"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_dl_write /bench/arcio-cold
  echo "  Waiting for ArcIO Cold PVC 2,000 x 64KiB files to pack & tier to S3 COLD_PACK..."
  sleep 2
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="1s" --overwrite >/dev/null
  for _ in $(seq 1 45); do
    ST=$(kubectl -n "$NS" exec "$WRITER" -- getfattr --only-values -n user.arc.stat /bench/arcio-cold/fair_dl/s_01999.bin 2>/dev/null || true)
    if echo "$ST" | grep -q "tier=COLD_PACK"; then
      echo "  ArcIO Cold 2,000 small files packed to S3! ($ST)"
      break
    fi
    sleep 2
  done
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="disabled" --overwrite >/dev/null
fi

echo "  --- Epoch 1: Node B Cold DataLoader Read (2,000 x 64KiB, 16 threads) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_dl_read "$lbl" "$path" "Epoch1-Cold"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_dl_read "ArcIO (Cold S3 .tar)" /bench/arcio-cold "Epoch1-Cold"
  echo "  ArcIO Cold Reader .arc_stats io:"
  kubectl -n "$NS" exec "$READER" -- python3 -c 'import json; d=json.load(open("/bench/arcio-cold/.arc_stats")); print("   ", json.dumps(d["io"]), "ram_cache_bytes=", d["engine"]["node_ram_cache_bytes"])'
fi

echo "  --- Epoch 2: Node B Warm DataLoader Re-Read (2,000 x 64KiB, 16 threads) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_dl_read "$lbl" "$path" "Epoch2-Warm"
  clean_dir "$WRITER" "$path"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_dl_read "ArcIO (Cold S3 .tar)" /bench/arcio-cold "Epoch2-Warm"
  clean_dir "$WRITER" /bench/arcio-cold
fi

echo ""
echo "[F5] Sustained 60-Second 4KB Random Overwrite Stability (4 x 128MiB, bs=4K, 60s) & Sync Random Write (fsync=1, 15s)"
echo "  --- 60s Sustained 4KB Random Overwrite (tests slice fragmentation / compaction decay) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  run_fio_json "$WRITER" "$lbl" "$path" 1 --name=sust_rw --rw=randwrite --bs=4K --size=128M --numjobs=4 --time_based --runtime=60
done
echo "  --- 15s 4KB Sync Random Write (fsync=1, 4 streams) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  run_fio_json "$WRITER" "$lbl" "$path" 1 --name=sync_rw --rw=randwrite --bs=4K --size=32M --numjobs=4 --fsync=1 --time_based --runtime=15
done

echo ""
echo "[F6] Cross-Node RWX Immediate Visibility (Node A write+close -> Node B immediate read+verify, 50 x 64KiB)"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  kubectl -n "$NS" exec "$WRITER" -- mkdir -p "$path/fair_rwx"
  python3 - "$NS" "$WRITER" "$READER" "$lbl" "$path" <<'PY'
import hashlib, subprocess, sys, time
ns, writer, reader, label, base = sys.argv[1:]
# Run 50 cross-node ping-pongs using persistent python processes via subprocess stdin/stdout
w_code = f"""
import os, sys, time
d = {base!r} + "/fair_rwx"
for line in sys.stdin:
    i = int(line.strip())
    data = (f"payload-{{i:04d}}-" * 4096)[:65536].encode()
    p = os.path.join(d, f"vis_{{i:04d}}.bin")
    t0 = time.perf_counter()
    with open(p, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    dt = (time.perf_counter() - t0) * 1000.0
    print(f"OK {{dt:.3f}}", flush=True)
"""
r_code = f"""
import os, sys, time
d = {base!r} + "/fair_rwx"
for line in sys.stdin:
    i = int(line.strip())
    expected = (f"payload-{{i:04d}}-" * 4096)[:65536].encode()
    p = os.path.join(d, f"vis_{{i:04d}}.bin")
    t0 = time.perf_counter()
    try:
        with open(p, "rb") as f:
            got = f.read()
        ok = (got == expected)
    except Exception as e:
        ok = False
    dt = (time.perf_counter() - t0) * 1000.0
    print(f"{{1 if ok else 0}} {{dt:.3f}}", flush=True)
"""
pw = subprocess.Popen(["kubectl", "-n", ns, "exec", "-i", writer, "--", "python3", "-c", w_code],
                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
pr = subprocess.Popen(["kubectl", "-n", ns, "exec", "-i", reader, "--", "python3", "-c", r_code],
                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
w_lats, r_lats, ok_cnt = [], [], 0
for i in range(50):
    pw.stdin.write(f"{i}\n"); pw.stdin.flush()
    w_res = pw.stdout.readline().strip().split()
    pr.stdin.write(f"{i}\n"); pr.stdin.flush()
    r_res = pr.stdout.readline().strip().split()
    w_lats.append(float(w_res[1]))
    if r_res[0] == "1":
        ok_cnt += 1
    r_lats.append(float(r_res[1]))
pw.stdin.close(); pr.stdin.close(); pw.wait(); pr.wait()
w_lats.sort(); r_lats.sort()
print(f"  {label:<22} | visible: {ok_cnt}/50 | write+fsync avg {sum(w_lats)/50:5.2f}ms (p99 {w_lats[49]:6.2f}ms) | remote read avg {sum(r_lats)/50:5.2f}ms (p99 {r_lats[49]:6.2f}ms)")
PY
  clean_dir "$WRITER" "$path"
done

echo ""
echo "=========================================================================================================="
echo " Fair Cross-Node Benchmark Complete!"
echo "=========================================================================================================="