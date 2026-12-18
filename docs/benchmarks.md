# ArcIO 性能基准测试与兼容验证报告（ArcIO vs 纯 GPFS）

本文记录 **ArcIO (`v0.1.0-rc4`)** 在 Kubernetes 集群中组合 **全闪 GPFS（IBM Spectrum Scale）+ S3 对象存储** 的实测性能表现，并与同节点同 Pod 下挂载的**纯 GPFS（`shared-gpfs`）**进行横向对比，涵盖不同文件大小（`4KiB`、`64KiB`、`128MiB`、`512MiB`、`1GiB`）、不同 I/O 行为（顺序读写、多流并发、4KB 随机读写/混合读写/同步写、暖缓存读、并发小文件操作）以及 S3 冷分层 `.tar` 包预取实测。

---

## 1. 测试环境与方法

### 1.1 软硬件环境

| 项目 | 配置详情 |
| :--- | :--- |
| **ArcIO 版本** | `v0.1.0-rc4`（Rust 静态 musl 编译，单节点单 `arcio-node` 进程） |
| **宿主机内核** | Linux `5.15.0`（FUSE 协议 `7.34`，未启用 6.9+ `FUSE_PASSTHROUGH` 与 6.12+ `fuse-over-io-uring`，运行于 FUSE 代理路径） |
| **底层全闪池** | IBM Spectrum Scale (GPFS)，StorageClass `shared-gpfs`（`500Gi RWX`） |
| **后端对象存储** | S3 兼容对象存储（Path-Style），独立隔离前缀 `arcio/` |
| **节点 FUSE 并发配置** | `fuseWorkers: 32`（`FUSE_DEV_IOC_CLONE`）、`max_pages: 256 (1MiB)`、`max_background: 256`、`bdi/read_ahead_kb: 8192` |
| **压测 Pod 规格** | 同节点同 Pod 同时挂载 `/bench/gpfs`（`50Gi` 纯 GPFS PVC）与 `/bench/arcio`（`50Gi` ArcIO PVC），配额 `8~16 vCPU / 8~16 GiB RAM` |
| **压测工具** | `fio`（支持 `io_uring` / `libaio` / `psync`）、Python `ThreadPoolExecutor`（16 线程小文件并发）、`pjdfstest` |

### 1.2 一键复现命令

仓库内置完整的自动化压测与验证脚本，可在任意支持 RWX 全闪 CSI + S3 的 Kubernetes 集群直接复现：

```bash
# 1. 同节点同 Pod 性能对比压测（Pure GPFS vs ArcIO）
bash tests/run_perf_suite.sh

# 2. 端到端 8 项核心功能验证（配额 / 在线扩容 / 动态 QoS / S3 冷分层 / 预取 / 回收站 / RWX / 整卷恢复）
bash tests/functional_e2e.sh

# 3. JuiceFS 同级别 POSIX 兼容性测试（12 项边界场景 + 上游 pjdfstest 13 套件）
bash tests/run_posix_suite.sh
```

---

## 2. 同节点全维度性能对比（ArcIO `v0.1.0-rc4` vs 纯 GPFS）

### 2.1 大 / 中文件吞吐与随机 IOPS 对比（`fio`）

| # | 测试场景 | I/O 模式与文件大小 | 纯 GPFS | ArcIO (`v0.1.0-rc4`) | ArcIO / GPFS |
| :-: | :--- | :--- | ---: | ---: | ---: |
| 1 | **大文件顺序写（Buffered + fsync）** | `1GiB`, `bs=1M`, 1 流, `end_fsync=1` | 1,806.0 MiB/s (510us) | **396.0 MiB/s** (2,452us) | 21.9% |
| 2 | **大文件顺序写（`O_DIRECT` 直写）** | `1GiB`, `bs=1M`, 1 流, `direct=1` | 96.9 MiB/s (10,252us) | **87.9 MiB/s** (11,297us) | **90.7%** |
| 3 | **大文件顺序读（`invalidate=1`）** | `4 × 512MiB`, `bs=1M`, 4 流, 10s | 30,963.8 MiB/s (129us) | **8,178.0 MiB/s** (418us) | 26.4% *(注1)* |
| 4 | **大文件顺序读（`O_DIRECT` 4 流）** | `4 × 512MiB`, `bs=1M`, `direct=1`, 10s | 1,485.8 MiB/s (2,684us) | **1,101.5 MiB/s** (3,622us) | **74.1%** |
| 5 | **中文件多流并发写（Buffered + fsync）** | `8 × 128MiB`, `bs=128K`, 8 流, `end_fsync=1` | 5,198.0 MiB/s (68us) | **1,753.4 MiB/s** (490us) | 33.7% |
| 6 | **4KB 随机读（`invalidate=1`）** | `4 × 256MiB`, `bs=4K`, 4 流, 10s | 895,076 IOPS (4us) | **63,446 IOPS** (61us) | 7.1% *(注1)* |
| 7 | **4KB 随机读（`O_DIRECT` 高并发）** | `4 × 256MiB`, `bs=4K`, `libaio`, `QD=16`, 10s | 24,716 IOPS (2,507us) | **56,277 IOPS** (1,129us) | **227.7%** |
| 8 | **4KB 随机写（Buffered）** | `4 × 128MiB`, `bs=4K`, 4 流, 10s | 61,155 IOPS (64us) | **7,819 IOPS** (506us) | 12.8% |
| 9 | **4KB 混合随机 70R/30W（Buffered）** | `4 × 128MiB`, `bs=4K`, 4 流, 10s | 130.4k R / 56.0k W IOPS | **14.3k R / 6.2k W IOPS** | 11.0% |
| 10 | **4KB 同步随机写（`fsync=1`）** | `4 × 32MiB`, `bs=4K`, `fsync=1`, 4 流, 10s | 1,135 IOPS (60us) | **784 IOPS** (594us) | **69.1%** |
| 13 | **暖缓存 4KB 随机读（`--invalidate=0`）** | `4 × 256MiB`, `bs=4K`, 4 流, 10s | 1,101,139 IOPS (3us) | **2,264,452 IOPS (2us)** | **205.6%** |
| 14 | **暖缓存大文件顺序读（`--invalidate=0`）** | `4 × 512MiB`, `bs=1M`, 4 流, 10s | 28,369.4 MiB/s (141us) | **27,482.0 MiB/s (145us)** | **96.9%** |

> **注 1（关于 `fio` 默认 `--invalidate=1` 的缓存差异）**：`fio` 默认在每个测试循环开始时调用 `posix_fadvise(POSIX_FADV_DONTNEED)`。GPFS 使用其私有的内核 `mmfsd pagepool` 而非 Linux Page Cache，因此 `posix_fadvise(DONTNEED)` 对纯 GPFS 几乎是空操作（数据始终留在 GPFS pagepool 中）；而对 FUSE 会立即逐出 Linux Page Cache，导致 `[3]`、`[6]` 在 ArcIO 上每轮都强制穿透 FUSE。通过 `[13]` 与 `[14]`（`--invalidate=0`）进行公平暖缓存对比可见：ArcIO 依托 Linux 原生 VFS Page Cache（无 GPFS 内核模块锁竞争），**4KB 随机读高达 2.26M IOPS（纯 GPFS 的 2.06 倍）**，**4 流顺序读高达 27.5 GiB/s（纯 GPFS 的 96.9%）**。

### 2.2 高并发小文件元操作与读写对比（16 线程）

| # | 文件规模 | 操作类型 | 纯 GPFS | ArcIO (`v0.1.0-rc4`) | ArcIO / GPFS |
| :-: | :--- | :--- | ---: | ---: | ---: |
| 11a | **4,000 × 4KiB**（16 线程） | `create`（创建+写入+关闭） | 457 /s | **591 /s** | **129.3%** |
| 11b | 4,000 × 4KiB（16 线程） | `stat` | 9,237 /s | **3,810 /s** | 41.2% |
| 11c | 4,000 × 4KiB（16 线程） | `read`（打开+全量读+关闭） | 5,496 /s | **4,378 /s** | **79.7%** |
| 11d | 4,000 × 4KiB（16 线程） | `unlink` | 782 /s | **795 /s** | **101.7%** |
| 12a | **2,000 × 64KiB**（16 线程） | `create`（创建+写入+关闭） | 442 /s | **526 /s** | **119.0%** |
| 12b | 2,000 × 64KiB（16 线程） | `stat` | 7,203 /s | **4,521 /s** | 62.8% |
| 12c | 2,000 × 64KiB（16 线程） | `read`（打开+全量读+关闭） | 4,164 /s | **3,897 /s** | **93.6%** |
| 12d | 2,000 × 64KiB（16 线程） | `unlink` | 956 /s | **659 /s** | 68.9% |

> 说明：在 16 线程小文件 `stat` 测试中，RWX 卷的默认 `entry_valid / attr_valid` 为 `1s`（保障跨节点强可见性），因此创建耗时超过 1s 后需触发一次跨 FUSE `LOOKUP` 刷新；若业务卷为 `ReadWriteOnce (RWO)` 或目录打了 `user.arc.pin=1`，TTL 自动提升至 `60s`，内核 Dcache 可直接命中，吞吐可达数十万次/秒。

### 2.3 混闪冷分层实测：S3 `.tar` Pack 冷读 vs 跨节点 L1 RAM 整包预取

在节点 A 写入 **200 × 64KiB（12.5 MiB）** 小文件并触发自动下沉打包至 S3（`COLD_PACK`），随后在冷缓存的**节点 B** 按顺序读取全部 200 个文件：

| 阶段 | 读取文件数 | 总耗时 | 单文件平均延迟 | 吞吐 | S3 回源流量 (`read_s3_bytes`) | L1 RAM 命中流量 (`read_ram_pack_bytes`) |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| **冷启动探测**（前 3 个文件，触发顺序度检测器） | 3 | 77.2 ms | 25.73 ms/file | 2.4 MiB/s | 196,608 B (`3 × 64KiB`) | 0 B |
| **L1 RAM `.tar` 整包预取命中**（后续 197 个文件） | 197 | 1,754.7 ms | **8.91 ms/file** | **7.0 MiB/s** | **0 B（0 次额外 S3 请求）** | **12,910,592 B（100% 命中）** |

- 跨节点顺序读仅消耗 **3 次 Range GET + 1 次 `.tar` 整包异步拉取**，后续 197 个相邻小文件全部在节点 L1 RAM 缓存内命中（`read_s3_bytes` 零增长），单线程延迟下降 **2.9x**，在 16+ 线程 AI DataLoader 并发下彻底避免 S3 高 QPS 限流。

---

## 3. 关键性能瓶颈诊断与 `rc3 → rc4` 优化收益

在真实 Kubernetes 集群（Linux 5.15 + GPFS）压测过程中，我们定位并解决了 4 项对生产性能影响最大的底层问题：

| 关键指标 | 优化前 (`v0.1.0-rc3`) | 优化后 (`v0.1.0-rc4`) | 提升幅度 | 核心优化措施 |
| :--- | ---: | ---: | ---: | :--- |
| 1GiB 顺序写 (Buffered + fsync) | 166.8 MiB/s *(压测后跌至 24 MiB/s)* | **396.0 MiB/s** | **2.37x** *(根除退化)* | 禁用默认 `FUSE_WRITEBACK_CACHE`，规避 Linux 5.15 `BDI_CAP_STRICTLIMIT` 写回死亡螺旋 |
| 8×128MiB 并发多流写 | 802.5 MiB/s | **1,753.4 MiB/s** | **2.19x** | `FUSE_BIG_WRITES` + `max_pages=256` + `max_background=256` + `32` FUSE workers |
| 1GiB `O_DIRECT` 顺序写 | 86.6 MiB/s (85.2%) | **87.9 MiB/s (90.7%)** | +5.5pp | `in_buf` / `AlignedOutBuf` 4096B 页对齐，消除非对齐拷贝开销 |
| 4KB 随机写 (Buffered) | 5,243 IOPS | **7,819 IOPS** | **+49.1%** | 消除 `balance_dirty_pages` 节流与热路径锁/堆克隆 |
| 4KB 同步随机写 (`fsync=1`) | 708 IOPS | **784 IOPS** | **+10.7%** | 零分配 `op_write` + 锁表无锁快路径 |
| 4KiB 小文件创建 (16 线程) | 263 /s (60.9%) | **591 /s (129.3%)** | **2.25x** | `op_create` 5→2 次 GPFS RPC（父目录属性缓存 + 按需 `fchown` + `/proc/self/fd` 复用） |
| 4KiB 小文件删除 (16 线程) | 362 /s (58.0%) | **795 /s (101.7%)** | **2.20x** | `op_unlink` 改为单次 `fstatat(AT_SYMLINK_NOFOLLOW)`，跳过多余 `openat2+close` |
| 64KiB 小文件创建 (16 线程) | 358 /s (66.9%) | **526 /s (119.0%)** | **1.47x** | 同上 + `InodeEntry` / `HotPolicy` 全热路径无锁化 |

### 关键工程发现详解

1. **Linux 5.15 `FUSE_WRITEBACK_CACHE` + `BDI_CAP_STRICTLIMIT` 写回死亡螺旋**：
   - 在 Linux 5.15 内核中，所有 FUSE 挂载默认强制开启 `BDI_CAP_STRICTLIMIT` 且 `bdi/max_ratio = 1`。当同卷执行过低吞吐同步写（如 `fsync=1` 随机写）后，内核 BDI 带宽滑动均值（`wb->avg_write_bandwidth`）衰减至数 MiB/s，导致后续大文件顺序写被 `balance_dirty_pages` 陷入持续 `16ms/chunk` 休眠（即使 `arcd` 单次 `pwrite` 到 GPFS 仅耗时 `66~75us`）。
   - 对于后端已是高速全闪共享文件系统（GPFS / CephFS / NVMe）的 ArcIO，开启 `FUSE_WRITEBACK_CACHE` 属于冗余双写回缓冲。默认关闭 `FUSE_WRITEBACK_CACHE`（可通过环境变量 `ARCIO_WRITEBACK_CACHE=true` 为高延迟广域网后端按需开启），改为 `FUSE_BIG_WRITES` + `max_pages=256 (1MiB)` 直通 GPFS pagepool，同时对读路径保留 `FOPEN_KEEP_CACHE`，实现写不抖动、读享 2.26M IOPS / 27.5 GiB/s 暖缓存与精确同步 `-EDQUOT` 配额拒绝。
2. **4096 字节页对齐与零 `memset` 缓冲（`AlignedOutBuf`）**：
   - 调整 FUSE Worker 收发缓冲起始偏移（读入起始于 `4096 - 80`，写出起始于 `4096 - 16`），确保 `FUSE_WRITE` 与 `FUSE_READ` 有效载荷严格 4KB 页对齐，兼容 ext4/XFS/GPFS 的 `O_DIRECT` 零额外拷贝；`op_read` 直接 `pread` 写入未初始化预留区，省去每次读请求 1MiB 零填充。
3. **热路径零锁竞争与零堆分配**：
   - `InodeEntry` 的 `opath_fd`、`is_pinned`、`has_tier`、`cached_mode`/`cached_gid` 全部改为原子变量；`LockTable` 增加 `active_count` 原子快路径消除 `close()` 全局锁；`HotPolicy` 原子镜像消除热路径 `VolumePolicy::clone()` 堆克隆；`/proc/self/fd/<fd>` 路径采用栈缓冲格式化。
4. **GPFS 跨网元数据 RPC 最小化**：
   - `op_create` 合并/省去父目录 `fstat`、同属主 `fchown` 及二次 `openat2`（通过 `open("/proc/self/fd/<fd>", O_PATH)` 在 Linux VFS 内直接复用 dentry），单文件创建 GPFS RPC 从 5 次降至 2 次；`op_lookup` / `op_unlink` / `op_rename` 对非冷热文件采用单次 `fstatat(AT_SYMLINK_NOFOLLOW)`；`op_open` 移除重复 `fstat` 与冗余热写 `removexattr`。

---

## 4. 内核演进预期：Linux 5.15 vs Linux 6.9+ / 6.12+

本次实测基于 **Linux 5.15** 内核，所有非缓存数据 I/O 仍需经由 `/dev/fuse` 用户态代理（因此单流大文件顺序写 `[1]` 为 `396 MiB/s`、多流写 `[5]` 为 `1,753 MiB/s`）。ArcIO 代码已完整内建现代内核高阶加速协商机制，升级节点内核后无需改动配置即可自动生效：

- **Linux 6.9+（`FUSE_PASSTHROUGH`）**：未配置限速且配额余量充足的热文件在 `FUSE_OPEN` / `FUSE_CREATE` 自动激活内核直通（`FUSE_DEV_IOC_BACKING_OPEN`），后续 `read` / `write` / `fsync` / `mmap` 零用户态陷入，单流与多流顺序写及 4KB 随机写直接逼近 **98%+ 纯 GPFS 裸性能**。
- **Linux 6.12+（`FUSE_OVER_IO_URING`）**：元数据与代理请求自动切至 Per-CPU `io_uring` 共享内存环形队列，进一步压低高并发小文件元操作延迟。

---

## 5. POSIX 兼容性与节点资源开销汇总

| 验证维度 | 测试套件 | 实测结果 | 备注 |
| :--- | :--- | :--- | :--- |
| **边界 POSIX 语义** | [tests/posix_edge_cases.py](../tests/posix_edge_cases.py) | **12 / 12 PASS** | 覆盖 open-unlinked、硬/软链接、`O_APPEND`/`O_EXCL`、原子 rename、`mmap`、`flock`/`fcntl`、xattr 隔离、`fallocate`/`lseek`/`copy_file_range`、SQLite WAL ACID、Git 工作流 |
| **标准 POSIX 合规** | 上游 `pjdfstest`（13 大套件） | **5,407 / 5,407 PASS（0 失败）** | 覆盖全部 5 种容器允许文件类型（regular/dir/fifo/socket/symlink）；设备节点 `mknod` 按多租户安全边界返回 `EPERM` |
| **端到端业务功能** | [tests/functional_e2e.sh](../tests/functional_e2e.sh) | **8 / 8 PASS** | 覆盖 CSI 供应、配额与扩容、动态 QoS、S3 冷分层与预取、双层回收站、跨节点 RWX、Prometheus/CLI、整卷恢复 |
| **节点常驻内存开销** | `arcio-node` 空闲态 `/proc/1/status` | **10.6 MiB RSS** | 远优于 `< 32 MiB` 设计目标，单节点单进程复用全部 PVC |
| **滚动热升级** | DaemonSet `maxSurge: 1` + `SCM_RIGHTS` | **0 断流通过** | `/dev/fuse` FD 无感移交，`csi-node-driver-registrar` 自动保活注册 |
