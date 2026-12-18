#!/usr/bin/env bash
set -euo pipefail

GPFS_DIR="${1:-/bench/gpfs}"
ARCIO_DIR="${2:-/bench/arcio}"

# Detect best async ioengine supported by container seccomp profile
ASYNC_ENGINE="psync"
if fio --name=probe --filename=/tmp/fio_probe --rw=read --size=64k --ioengine=io_uring --iodepth=4 --output-format=terse >/dev/null 2>&1; then
  ASYNC_ENGINE="io_uring"
elif fio --name=probe --filename=/tmp/fio_probe --rw=read --size=64k --ioengine=libaio --direct=1 --iodepth=4 --output-format=terse >/dev/null 2>&1; then
  ASYNC_ENGINE="libaio"
fi
rm -f /tmp/fio_probe

echo "=========================================================================================="
echo " ArcIO vs Pure GPFS Performance Benchmark (async_engine=${ASYNC_ENGINE})"
echo " GPFS : $GPFS_DIR"
echo " ArcIO: $ARCIO_DIR"
echo "=========================================================================================="

run_fio() {
  local label="$1"
  local dir="$2"
  shift 2
  mkdir -p "$dir/fio_run"
  rm -rf "$dir/fio_run"/*
  local out
  out=$(fio --directory="$dir/fio_run" --output-format=terse --group_reporting "$@" 2>&1 | grep -E '^[0-9]+;' | tail -n 1 || true)
  if [ -z "$out" ]; then
    printf "  %-28s | ERROR (fio failed)\n" "$label"
    rm -rf "$dir/fio_run"
    return 1
  fi
  # terse v3:
  # read:  bw KB/s=$7, iops=$8, clat mean us=$16
  # write: bw KB/s=$48, iops=$49, clat mean us=$57
  local r_bw r_iops r_lat w_bw w_iops w_lat
  r_bw=$(echo "$out" | awk -F';' '{printf "%.1f", $7/1024}')
  r_iops=$(echo "$out" | awk -F';' '{printf "%.0f", $8}')
  r_lat=$(echo "$out" | awk -F';' '{printf "%.0f", $16}')
  w_bw=$(echo "$out" | awk -F';' '{printf "%.1f", $48/1024}')
  w_iops=$(echo "$out" | awk -F';' '{printf "%.0f", $49}')
  w_lat=$(echo "$out" | awk -F';' '{printf "%.0f", $57}')
  printf "  %-28s | R: %8s MiB/s (%7s IOPS, %6sus) | W: %8s MiB/s (%7s IOPS, %6sus)\n" \
    "$label" "$r_bw" "$r_iops" "$r_lat" "$w_bw" "$w_iops" "$w_lat"
  rm -rf "$dir/fio_run"
}

run_small_files() {
  local label="$1"
  local dir="$2"
  local count="$3"
  local fsize="$4"
  python3 - "$label" "$dir" "$count" "$fsize" <<'PY'
import os, sys, time, shutil
from concurrent.futures import ThreadPoolExecutor

label, base, count, fsize = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
d = os.path.join(base, f"small_{fsize}")
shutil.rmtree(d, ignore_errors=True)
os.makedirs(d, exist_ok=True)
payload = b"A" * fsize
workers = 16

def create_one(i):
    with open(os.path.join(d, f"f_{i:06d}.bin"), "wb") as f:
        f.write(payload)

def stat_one(i):
    os.stat(os.path.join(d, f"f_{i:06d}.bin"))

def read_one(i):
    with open(os.path.join(d, f"f_{i:06d}.bin"), "rb") as f:
        assert len(f.read()) == fsize

def unlink_one(i):
    os.unlink(os.path.join(d, f"f_{i:06d}.bin"))

with ThreadPoolExecutor(max_workers=workers) as ex:
    t0 = time.perf_counter(); list(ex.map(create_one, range(count))); dt_c = time.perf_counter() - t0
    t0 = time.perf_counter(); list(ex.map(stat_one, range(count)));   dt_s = time.perf_counter() - t0
    t0 = time.perf_counter(); list(ex.map(read_one, range(count)));   dt_r = time.perf_counter() - t0
    t0 = time.perf_counter(); list(ex.map(unlink_one, range(count))); dt_u = time.perf_counter() - t0

shutil.rmtree(d, ignore_errors=True)
print(f"  {label:<28} | create: {count/dt_c:7.0f}/s | stat: {count/dt_s:8.0f}/s | read: {count/dt_r:7.0f}/s | unlink: {count/dt_u:7.0f}/s")
PY
}

echo ""
echo "[1] Large File Sequential Write - Buffered + fsync (1GiB, bs=1M, 1 stream)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=sw --rw=write --bs=1M --size=1G --numjobs=1 --end_fsync=1
run_fio "ArcIO"     "$ARCIO_DIR" --name=sw --rw=write --bs=1M --size=1G --numjobs=1 --end_fsync=1

echo ""
echo "[2] Large File Sequential Write - Direct/Uncached (1GiB, bs=1M, 1 stream, O_DIRECT)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=swd --rw=write --bs=1M --size=1G --numjobs=1 --direct=1
run_fio "ArcIO"     "$ARCIO_DIR" --name=swd --rw=write --bs=1M --size=1G --numjobs=1 --direct=1

echo ""
echo "[3] Large File Sequential Read - Buffered Multi-Stream (4 x 512MiB, bs=1M, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=sr --rw=read --bs=1M --size=512M --numjobs=4 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=sr --rw=read --bs=1M --size=512M --numjobs=4 --time_based --runtime=10

echo ""
echo "[4] Large File Sequential Read - Direct/Uncached (4 x 512MiB, bs=1M, O_DIRECT, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=srd --rw=read --bs=1M --size=512M --numjobs=4 --direct=1 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=srd --rw=read --bs=1M --size=512M --numjobs=4 --direct=1 --time_based --runtime=10

echo ""
echo "[5] Medium Files Concurrent Multi-Stream Write (8 x 128MiB, bs=128K, end_fsync=1)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=mw --rw=write --bs=128K --size=128M --numjobs=8 --end_fsync=1
run_fio "ArcIO"     "$ARCIO_DIR" --name=mw --rw=write --bs=128K --size=128M --numjobs=8 --end_fsync=1

echo ""
echo "[6] 4KB Random Read - Buffered (4 x 256MiB, bs=4K, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rr --rw=randread --bs=4K --size=256M --numjobs=4 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rr --rw=randread --bs=4K --size=256M --numjobs=4 --time_based --runtime=10

echo ""
echo "[7] 4KB Random Read - Direct/Uncached (4 x 256MiB, bs=4K, O_DIRECT, iodepth=16, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rrd --rw=randread --bs=4K --size=256M --numjobs=4 --ioengine=libaio --direct=1 --iodepth=16 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rrd --rw=randread --bs=4K --size=256M --numjobs=4 --ioengine=libaio --direct=1 --iodepth=16 --time_based --runtime=10

echo ""
echo "[8] 4KB Random Write - Buffered (4 x 128MiB, bs=4K, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rw --rw=randwrite --bs=4K --size=128M --numjobs=4 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rw --rw=randwrite --bs=4K --size=128M --numjobs=4 --time_based --runtime=10

echo ""
echo "[9] 4KB Mixed Random 70R/30W - Buffered (4 x 128MiB, bs=4K, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rwm --rw=randrw --rwmixread=70 --bs=4K --size=128M --numjobs=4 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rwm --rw=randrw --rwmixread=70 --bs=4K --size=128M --numjobs=4 --time_based --runtime=10

echo ""
echo "[10] 4KB Sync Random Write (4 x 32MiB, bs=4K, fsync=1, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rws --rw=randwrite --bs=4K --size=32M --numjobs=4 --fsync=1 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rws --rw=randwrite --bs=4K --size=32M --numjobs=4 --fsync=1 --time_based --runtime=10

echo ""
echo "[11] Small Files Workload (4,000 x 4KiB, 16 threads)"
run_small_files "Pure GPFS (4KiB)" "$GPFS_DIR" 4000 4096
run_small_files "ArcIO     (4KiB)" "$ARCIO_DIR" 4000 4096

echo ""
echo "[12] Small Files Workload (2,000 x 64KiB, 16 threads)"
run_small_files "Pure GPFS (64KiB)" "$GPFS_DIR" 2000 65536
run_small_files "ArcIO     (64KiB)" "$ARCIO_DIR" 2000 65536

echo ""
echo "[13] Warm Cache 4KB Random Read (4 x 256MiB, bs=4K, --invalidate=0, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=rrw --rw=randread --bs=4K --size=256M --numjobs=4 --invalidate=0 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=rrw --rw=randread --bs=4K --size=256M --numjobs=4 --invalidate=0 --time_based --runtime=10

echo ""
echo "[14] Warm Cache Large Sequential Read (4 x 512MiB, bs=1M, --invalidate=0, 10s)"
run_fio "Pure GPFS" "$GPFS_DIR"  --name=srw --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0 --time_based --runtime=10
run_fio "ArcIO"     "$ARCIO_DIR" --name=srw --rw=read --bs=1M --size=512M --numjobs=4 --invalidate=0 --time_based --runtime=10
