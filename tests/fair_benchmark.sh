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
BENCH_ONLY="${BENCH_ONLY:-all}" # all | io | meta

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
  kubectl -n "$NS" exec "$pod" -- rm -rf "$dir/fair_fio" "$dir/fair_dl" "$dir/fair_rwx" "$dir/fair_meta_w" "$dir/fair_meta_stat" "$dir/fair_meta_ls" "$dir/fair_meta_neg"
}

if [ "$BENCH_ONLY" = "all" ] || [ "$BENCH_ONLY" = "io" ]; then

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
  COLD_LARGE_OK=0
  for _ in $(seq 1 90); do
    ALL_LARGE=1
    for k in 0 1 2 3; do
      ST=$(kubectl -n "$NS" exec "$WRITER" -- getfattr --only-values -n user.arc.stat "/bench/arcio-cold/fair_fio/seq.${k}.0" 2>/dev/null || true)
      if ! echo "$ST" | grep -q "tier=COLD_LARGE"; then
        ALL_LARGE=0
        break
      fi
    done
    if [ "$ALL_LARGE" -eq 1 ]; then
      echo "  ArcIO Cold large files (4 x 512MiB) 100% tiered! ($ST)"
      COLD_LARGE_OK=1
      break
    fi
    sleep 2
  done
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="disabled" --overwrite >/dev/null
  if [ "$COLD_LARGE_OK" -ne 1 ]; then
    echo "  WARNING: ArcIO Cold large files did not finish tiering within 180s; skipping false cold read!" >&2
  fi
fi

echo "  --- Epoch 1: Node B First Read (100% Cold: zero page cache & zero local NVMe cache on Node B) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_fio_json "$READER" "$lbl" "$path" 0 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
done
if [ "$HAS_ARCIO_COLD" -eq 1 ] && [ "${COLD_LARGE_OK:-0}" -eq 1 ]; then
  run_fio_json "$READER" "ArcIO (Cold S3)" /bench/arcio-cold 0 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
fi

echo "  --- Epoch 2: Node B Warm Re-Read (same files, --invalidate=0) ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_fio_json "$READER" "$lbl" "$path" 1 --name=seq --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0
done
if [ "$HAS_ARCIO_COLD" -eq 1 ] && [ "${COLD_LARGE_OK:-0}" -eq 1 ]; then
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

fi # end io benchmarks

if [ "$BENCH_ONLY" = "all" ] || [ "$BENCH_ONLY" = "meta" ]; then

echo ""
echo "[F7-A] Parallel Metadata Write Lifecycle (16 threads): Multi-Dir Sharded (1,600 mkdir/rmdir + 4,000 0B create/rename/unlink) & Single-Dir Contention (2,000 0B)"
run_meta_write_sharded() {
  local label="$1"
  local path="$2"
  kubectl -n "$NS" exec -i "$WRITER" -- python3 - "$label" "$path" <<'PY'
import os, shutil, sys, time
from concurrent.futures import ThreadPoolExecutor

label, base = sys.argv[1], sys.argv[2]
root = os.path.join(base, "fair_meta_w", "sharded")
shutil.rmtree(root, ignore_errors=True)
os.makedirs(root, exist_ok=True)
workers = 16
dirs_per_w = 100
files_per_w = 250
for t in range(workers):
    os.makedirs(os.path.join(root, f"t_{t:02d}"), exist_ok=True)
    os.makedirs(os.path.join(root, f"f_{t:02d}"), exist_ok=True)

def bench(op_name, total, fn):
    t_all = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        per_thread = list(ex.map(fn, range(workers)))
    dt = time.perf_counter() - t_all
    lats = [x for sub in per_thread for x in sub]
    lats.sort()
    avg_ms = sum(lats) / len(lats)
    p99_ms = lats[int(len(lats) * 0.99)]
    print(f"  {label:<22} | sharded {op_name:<10} | {total/dt:8.0f} ops/s | avg: {avg_ms:6.3f}ms | p99: {p99_ms:7.3f}ms | wall: {dt:5.2f}s")

def do_mkdir(t):
    d = os.path.join(root, f"t_{t:02d}")
    res = []
    for i in range(dirs_per_w):
        t0 = time.perf_counter()
        os.mkdir(os.path.join(d, f"d_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_create(t):
    d = os.path.join(root, f"f_{t:02d}")
    res = []
    flags = os.O_CREAT | os.O_WRONLY | os.O_EXCL
    for i in range(files_per_w):
        t0 = time.perf_counter()
        fd = os.open(os.path.join(d, f"c_{i:04d}"), flags, 0o644)
        os.close(fd)
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_rename(t):
    d = os.path.join(root, f"f_{t:02d}")
    res = []
    for i in range(files_per_w):
        t0 = time.perf_counter()
        os.rename(os.path.join(d, f"c_{i:04d}"), os.path.join(d, f"r_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_unlink(t):
    d = os.path.join(root, f"f_{t:02d}")
    res = []
    for i in range(files_per_w):
        t0 = time.perf_counter()
        os.unlink(os.path.join(d, f"r_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_rmdir(t):
    d = os.path.join(root, f"t_{t:02d}")
    res = []
    for i in range(dirs_per_w):
        t0 = time.perf_counter()
        os.rmdir(os.path.join(d, f"d_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

bench("mkdir", workers * dirs_per_w, do_mkdir)
bench("create_0B", workers * files_per_w, do_create)
bench("rename", workers * files_per_w, do_rename)
bench("unlink_0B", workers * files_per_w, do_unlink)
bench("rmdir", workers * dirs_per_w, do_rmdir)
shutil.rmtree(root, ignore_errors=True)
PY
}

run_meta_write_singledir() {
  local label="$1"
  local path="$2"
  kubectl -n "$NS" exec -i "$WRITER" -- python3 - "$label" "$path" <<'PY'
import os, shutil, sys, time
from concurrent.futures import ThreadPoolExecutor

label, base = sys.argv[1], sys.argv[2]
root = os.path.join(base, "fair_meta_w", "single")
shutil.rmtree(root, ignore_errors=True)
os.makedirs(root, exist_ok=True)
workers = 16
per_w = 125
total = workers * per_w

def bench(op_name, fn):
    t_all = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        per_thread = list(ex.map(fn, range(workers)))
    dt = time.perf_counter() - t_all
    lats = [x for sub in per_thread for x in sub]
    lats.sort()
    avg_ms = sum(lats) / len(lats)
    p99_ms = lats[int(len(lats) * 0.99)]
    print(f"  {label:<22} | 1-dir   {op_name:<10} | {total/dt:8.0f} ops/s | avg: {avg_ms:6.3f}ms | p99: {p99_ms:7.3f}ms | wall: {dt:5.2f}s")

def do_create(t):
    res = []
    flags = os.O_CREAT | os.O_WRONLY | os.O_EXCL
    for i in range(per_w):
        t0 = time.perf_counter()
        fd = os.open(os.path.join(root, f"s_{t:02d}_{i:04d}"), flags, 0o644)
        os.close(fd)
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_rename(t):
    res = []
    for i in range(per_w):
        t0 = time.perf_counter()
        os.rename(os.path.join(root, f"s_{t:02d}_{i:04d}"), os.path.join(root, f"m_{t:02d}_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

def do_unlink(t):
    res = []
    for i in range(per_w):
        t0 = time.perf_counter()
        os.unlink(os.path.join(root, f"m_{t:02d}_{i:04d}"))
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

bench("create_0B", do_create)
bench("rename", do_rename)
bench("unlink_0B", do_unlink)
shutil.rmtree(root, ignore_errors=True)
PY
}

echo "  --- Sharded 16-Dir Parallel Metadata Writes ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  run_meta_write_sharded "$lbl" "$path"
done
echo "  --- Single-Dir 16-Thread Contention Metadata Writes ---"
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_meta_write_singledir "$lbl" "$path"
  clean_dir "$WRITER" "$path"
done

echo ""
echo "[F7-B] Cross-Node stat/lookup (16 dirs x 250 = 4,000 files x 20KiB, 16 threads): Epoch 1 (True Cold) & Epoch 2 (Warm Dcache, 20x1,024 inside 1s TTL)"
prep_meta_tree() {
  local base="$1"
  local subdir="$2"
  local ndirs="$3"
  local nfiles="$4"
  local bigfiles="$5"
  kubectl -n "$NS" exec -i "$WRITER" -- python3 - "$base" "$subdir" "$ndirs" "$nfiles" "$bigfiles" <<'PY'
import os, shutil, sys
from concurrent.futures import ThreadPoolExecutor

base, subdir, ndirs, nfiles, bigfiles = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
root = os.path.join(base, subdir)
shutil.rmtree(root, ignore_errors=True)
tree = os.path.join(root, "tree")
os.makedirs(tree, exist_ok=True)
payload = b"M" * 20480  # 20KiB >= 16KiB pinMaxFileSize so ArcIO Cold PVC tiers all files to S3 COLD_PACK

def w_dir(d_idx):
    d = os.path.join(tree, f"d_{d_idx:02d}")
    os.makedirs(d, exist_ok=True)
    for i in range(nfiles):
        with open(os.path.join(d, f"f_{i:04d}.bin"), "wb") as f:
            f.write(payload)

with ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(w_dir, range(ndirs)))

if bigfiles > 0:
    big = os.path.join(root, "bigdir")
    os.makedirs(big, exist_ok=True)
    def w_big(chunk):
        s, e = chunk
        for i in range(s, e):
            with open(os.path.join(big, f"b_{i:05d}.bin"), "wb") as f:
                f.write(payload)
    step = max(1, bigfiles // 16)
    chunks = [(i, min(bigfiles, i + step)) for i in range(0, bigfiles, step)]
    with ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(w_big, chunks))
PY
}

wait_cold_meta_tiered() {
  local subdir="$1"
  local check_paths="$2"
  echo "  Waiting for ArcIO Cold PVC metadata files in $subdir to tier to S3 COLD_PACK..."
  sleep 2
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="1s" --overwrite >/dev/null
  for _ in $(seq 1 60); do
    ALL_COLD=1
    for rel in $check_paths; do
      ST=$(kubectl -n "$NS" exec "$WRITER" -- getfattr --only-values -n user.arc.stat "/bench/arcio-cold/${subdir}/${rel}" 2>/dev/null || true)
      if ! echo "$ST" | grep -q "tier=COLD_PACK"; then
        ALL_COLD=0
        break
      fi
    done
    if [ "$ALL_COLD" -eq 1 ]; then
      echo "  ArcIO Cold metadata dataset 100% tiered to S3 COLD_PACK!"
      break
    fi
    sleep 2
  done
  kubectl -n "$NS" annotate pvc bench-arcio-cold-pvc arcio.io/cool-after="disabled" --overwrite >/dev/null
}

run_cross_stat() {
  local label="$1"
  local path="$2"
  kubectl -n "$NS" exec -i "$READER" -- python3 - "$label" "$path" <<'PY'
import os, sys, time
from concurrent.futures import ThreadPoolExecutor

label, base = sys.argv[1], sys.argv[2]
tree = os.path.join(base, "fair_meta_stat", "tree")
workers = 16
nfiles = 250

def stat_dir(d_idx):
    d = os.path.join(tree, f"d_{d_idx:02d}")
    res = []
    for i in range(nfiles):
        p = os.path.join(d, f"f_{i:04d}.bin")
        t0 = time.perf_counter()
        st = os.stat(p)
        assert st.st_size == 20480
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

# Epoch 1: True Cold stat on Node B
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=workers) as ex:
    per = list(ex.map(stat_dir, range(workers)))
dt = time.perf_counter() - t_all
lats = sorted(x for sub in per for x in sub)
print(f"  {label:<22} (Epoch1-Cold) | {4000/dt:8.0f} stat/s | avg: {sum(lats)/len(lats):6.3f}ms | p99: {lats[int(len(lats)*0.99)]:7.3f}ms | wall: {dt:5.2f}s")

# Epoch 2: Warm stat guaranteed strictly inside 1s TTL (pre-warm 1,024 files, then 20 passes = 20,480 stats)
warm_per_w = 64
warm_passes = 20
def warm_prep(d_idx):
    d = os.path.join(tree, f"d_{d_idx:02d}")
    for i in range(warm_per_w):
        os.stat(os.path.join(d, f"f_{i:04d}.bin"))

def stat_warm(d_idx):
    d = os.path.join(tree, f"d_{d_idx:02d}")
    paths = [os.path.join(d, f"f_{i:04d}.bin") for i in range(warm_per_w)]
    res = []
    for _ in range(warm_passes):
        for p in paths:
            t0 = time.perf_counter()
            st = os.stat(p)
            assert st.st_size == 20480
            res.append((time.perf_counter() - t0) * 1000.0)
    return res

with ThreadPoolExecutor(max_workers=workers) as ex:
    list(ex.map(warm_prep, range(workers)))
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=workers) as ex:
    per = list(ex.map(stat_warm, range(workers)))
dt = time.perf_counter() - t_all
lats = sorted(x for sub in per for x in sub)
tot = workers * warm_per_w * warm_passes
print(f"  {label:<22} (Epoch2-Warm) | {tot/dt:8.0f} stat/s | avg: {sum(lats)/len(lats):6.3f}ms | p99: {lats[int(len(lats)*0.99)]:7.3f}ms | wall: {dt:5.2f}s")
PY
}

for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  prep_meta_tree "$path" "fair_meta_stat" 16 250 0
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  prep_meta_tree /bench/arcio-cold "fair_meta_stat" 16 250 0
  wait_cold_meta_tiered "fair_meta_stat" "tree/d_00/f_0249.bin tree/d_07/f_0249.bin tree/d_15/f_0249.bin"
fi
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_cross_stat "$lbl" "$path"
  clean_dir "$WRITER" "$path"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_cross_stat "ArcIO (Cold S3 stub)" /bench/arcio-cold
  clean_dir "$WRITER" /bench/arcio-cold
fi

echo ""
echo "[F7-C] Cross-Node Directory Walk & ls -la (READDIRPLUS): 16-Dir Tree (4,000 files) & 1-Dir Large Listing (2,000 files), Cold vs Warm"
run_cross_readdir() {
  local label="$1"
  local path="$2"
  kubectl -n "$NS" exec -i "$READER" -- python3 - "$label" "$path" <<'PY'
import os, sys, time
from concurrent.futures import ThreadPoolExecutor

label, base = sys.argv[1], sys.argv[2]
tree = os.path.join(base, "fair_meta_ls", "tree")
big = os.path.join(base, "fair_meta_ls", "bigdir")

def walk_one_dir(d_idx):
    d = os.path.join(tree, f"d_{d_idx:02d}")
    t0 = time.perf_counter()
    cnt = 0
    with os.scandir(d) as it:
        for ent in it:
            st = ent.stat(follow_symlinks=False)
            assert st.st_size == 20480
            cnt += 1
    assert cnt == 250
    return (time.perf_counter() - t0) * 1000.0

def scan_bigdir():
    t0 = time.perf_counter()
    cnt = 0
    with os.scandir(big) as it:
        for ent in it:
            st = ent.stat(follow_symlinks=False)
            assert st.st_size == 20480
            cnt += 1
    assert cnt == 2000
    return time.perf_counter() - t0

# Run 16-dir walk Cold, then synchronize 1s TTL expiry + single full warm-up if Cold exceeded 0.7s, then Epoch2-Warm
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=16) as ex:
    dlats = sorted(ex.map(walk_one_dir, range(16)))
dt_tree = time.perf_counter() - t_all
print(f"  {label:<22} (Epoch1-Cold) | 16-dir walk (4k): {4000/dt_tree:8.0f} ent/s | dir avg: {sum(dlats)/len(dlats):6.2f}ms | max: {dlats[-1]:6.2f}ms | wall: {dt_tree:5.2f}s")
if dt_tree > 0.7:
    time.sleep(1.1)
    with ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(walk_one_dir, range(16)))
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=16) as ex:
    dlats = sorted(ex.map(walk_one_dir, range(16)))
dt_tree = time.perf_counter() - t_all
print(f"  {label:<22} (Epoch2-Warm) | 16-dir walk (4k): {4000/dt_tree:8.0f} ent/s | dir avg: {sum(dlats)/len(dlats):6.2f}ms | max: {dlats[-1]:6.2f}ms | wall: {dt_tree:5.2f}s")

# Run 1-dir 2k ls -la Cold, then synchronize 1s TTL expiry + single full warm-up if Cold exceeded 0.7s, then Epoch2-Warm
dt_big = scan_bigdir()
print(f"  {label:<22} (Epoch1-Cold) | 1-dir ls-la (2k): {2000/dt_big:8.0f} ent/s | wall: {dt_big*1000:7.2f}ms")
if dt_big > 0.7:
    time.sleep(1.1)
    scan_bigdir()
dt_big = scan_bigdir()
print(f"  {label:<22} (Epoch2-Warm) | 1-dir ls-la (2k): {2000/dt_big:8.0f} ent/s | wall: {dt_big*1000:7.2f}ms")
PY
}

for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  prep_meta_tree "$path" "fair_meta_ls" 16 250 2000
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  prep_meta_tree /bench/arcio-cold "fair_meta_ls" 16 250 2000
  wait_cold_meta_tiered "fair_meta_ls" "tree/d_00/f_0249.bin tree/d_15/f_0249.bin bigdir/b_01999.bin"
fi
for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  run_cross_readdir "$lbl" "$path"
  clean_dir "$WRITER" "$path"
done
if [ "$HAS_ARCIO_COLD" -eq 1 ]; then
  run_cross_readdir "ArcIO (Cold S3 stub)" /bench/arcio-cold
  clean_dir "$WRITER" /bench/arcio-cold
fi

echo ""
echo "[F7-D] Cross-Node Negative Lookup (ENOENT Probing, 16 threads): Epoch 1 (4,000 Cold Misses) & Epoch 2 (20x1,024 Warm Negative Dcache)"
run_neg_lookup() {
  local label="$1"
  local path="$2"
  kubectl -n "$NS" exec -i "$READER" -- python3 - "$label" "$path" <<'PY'
import os, sys, time
from concurrent.futures import ThreadPoolExecutor

label, base = sys.argv[1], sys.argv[2]
d = os.path.join(base, "fair_meta_neg")
workers = 16
per_w = 250

def probe_cold(t):
    res = []
    for i in range(per_w):
        p = os.path.join(d, f"nonexistent_{t:02d}_{i:04d}.py")
        t0 = time.perf_counter()
        try:
            os.lstat(p)
            raise AssertionError("expected ENOENT")
        except FileNotFoundError:
            pass
        res.append((time.perf_counter() - t0) * 1000.0)
    return res

t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=workers) as ex:
    per = list(ex.map(probe_cold, range(workers)))
dt = time.perf_counter() - t_all
lats = sorted(x for sub in per for x in sub)
print(f"  {label:<22} (Epoch1-Cold) | {4000/dt:8.0f} miss/s | avg: {sum(lats)/len(lats):6.3f}ms | p99: {lats[int(len(lats)*0.99)]:7.3f}ms | wall: {dt:5.2f}s")

warm_per_w = 64
warm_passes = 20
def warm_prep(t):
    for i in range(warm_per_w):
        try:
            os.lstat(os.path.join(d, f"nonexistent_{t:02d}_{i:04d}.py"))
        except FileNotFoundError:
            pass

def probe_warm(t):
    paths = [os.path.join(d, f"nonexistent_{t:02d}_{i:04d}.py") for i in range(warm_per_w)]
    res = []
    for _ in range(warm_passes):
        for p in paths:
            t0 = time.perf_counter()
            try:
                os.lstat(p)
                raise AssertionError("expected ENOENT")
            except FileNotFoundError:
                pass
            res.append((time.perf_counter() - t0) * 1000.0)
    return res

with ThreadPoolExecutor(max_workers=workers) as ex:
    list(ex.map(warm_prep, range(workers)))
t_all = time.perf_counter()
with ThreadPoolExecutor(max_workers=workers) as ex:
    per = list(ex.map(probe_warm, range(workers)))
dt = time.perf_counter() - t_all
lats = sorted(x for sub in per for x in sub)
tot = workers * warm_per_w * warm_passes
print(f"  {label:<22} (Epoch2-Warm) | {tot/dt:8.0f} miss/s | avg: {sum(lats)/len(lats):6.3f}ms | p99: {lats[int(len(lats)*0.99)]:7.3f}ms | wall: {dt:5.2f}s")
PY
}

for entry in "${TARGETS[@]}"; do
  lbl="${entry%|*}"; path="${entry#*|}"
  clean_dir "$WRITER" "$path"
  kubectl -n "$NS" exec "$WRITER" -- mkdir -p "$path/fair_meta_neg"
  run_neg_lookup "$lbl" "$path"
  clean_dir "$WRITER" "$path"
done

fi # end meta benchmarks

echo ""
echo "=========================================================================================================="
echo " Fair Cross-Node Benchmark Complete!"
echo "=========================================================================================================="