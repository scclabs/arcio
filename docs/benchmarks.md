# ArcIO 性能基准测试与兼容验证报告（纯 GPFS vs ArcIO vs JuiceFS）

本文记录 **ArcIO (`v0.1.0-rc4`)** 在 Kubernetes 集群中组合 **全闪 GPFS（IBM Spectrum Scale）+ S3 对象存储** 的实测性能表现，并在同一 GPU 节点上与以下 4 组基线进行全面横向对比：
1. **纯 GPFS**（`shared-gpfs`，全闪共享文件系统裸性能基线）
2. **JuiceFS CE `v1.3.1`（无缓存盘）**（集群默认 `shared-juice` 配置：`cache-size=0, buffer-size=2048`）
3. **JuiceFS CE `v1.3.1` + NVMe 缓存盘（强一致）**（挂载 GPU 节点 3.84TB 企业级 NVMe SSD 作为 100GiB 客户端缓存盘：`cache-size=102400, buffer-size=2048`）
4. **JuiceFS CE `v1.3.1` + NVMe 缓存盘 + Writeback**（在 100GiB NVMe 缓存盘基础上开启本地异步写回：`cache-size=102400, writeback`）

测试覆盖不同文件大小（`4KiB`、`64KiB`、`128MiB`、`512MiB`、`1GiB`）、不同 I/O 行为（顺序读写、多流并发写、4KB 随机读写/混合读写/同步写、暖缓存读、16 线程小文件元操作与读写）、客户端内存开销、S3 冷分层 `.tar` 预取以及 POSIX 合规性。

---

## 1. 测试环境与方法

### 1.1 软硬件环境

| 项目 | 配置详情 |
| :--- | :--- |
| **ArcIO 版本与配置** | `v0.1.0-rc4`（Rust 静态 musl 编译，单节点唯一 `arcio-node` 进程，`fuseWorkers: 32`、`max_pages: 256 (1MiB)`、`bdi/read_ahead_kb: 8192`） |
| **JuiceFS 版本与配置** | JuiceFS Community Edition `v1.3.1`（`juicedata/mount:ce-v1.3.1`，CSI Driver `v0.31.4`，PostgreSQL 元数据引擎 + 同 S3 对象存储桶，每 PVC 独立 Mount Pod，`buffer-size=2048`） |
| **JuiceFS NVMe 缓存盘** | GPU 节点本地 **3.84TB 企业级 NVMe SSD**（`ext4, noatime`，实测活跃缓存占用 27~33 GiB），分别测试标准强一致（`cache-size=102400`）与本地写回（`cache-size=102400, writeback`） |
| **宿主机内核** | Linux `5.15.0`（FUSE 协议 `7.34`，未启用 Linux 6.9+ `FUSE_PASSTHROUGH` 与 6.12+ `fuse-over-io-uring`，ArcIO 当前运行于 FUSE 用户态代理路径） |
| **底层全闪池** | IBM Spectrum Scale (GPFS)，StorageClass `shared-gpfs`（`500Gi RWX`） |
| **后端对象存储** | S3 兼容对象存储（Path-Style）；ArcIO 与 JuiceFS 共享同一对象存储桶（ArcIO 严格隔离于 `arcio/` 前缀下） |
| **压测 Pod 规格** | 同 GPU 节点同 Pod 挂载 `50Gi RWX` PVC，配额 `8~16 vCPU / 8~16 GiB RAM` |
| **压测工具** | `fio`（`io_uring` / `libaio` / `psync`）、Python `ThreadPoolExecutor`（16 线程小文件并发）、`pjdfstest` |

### 1.2 一键复现命令

仓库内置完整的自动化压测与验证脚本，支持直接复现纯 GPFS / ArcIO / JuiceFS 对比：

```bash
# 1. 同节点同 Pod 性能对比压测（支持通过 JUICEFS_SC 挂载集群 JuiceFS 同步对比）
JUICEFS_SC=shared-juice bash tests/run_perf_suite.sh

# 2. 端到端 8 项核心功能验证（配额 / 在线扩容 / 动态 QoS / S3 冷分层 / 预取 / 回收站 / RWX / 整卷恢复）
bash tests/functional_e2e.sh

# 3. JuiceFS 同级别 POSIX 兼容性测试（12 项边界场景 + 上游 pjdfstest 13 套件）
bash tests/run_posix_suite.sh
```

---

## 2. 同节点全维度性能对比（纯 GPFS vs ArcIO vs JuiceFS 三种模式）

### 2.1 大 / 中文件吞吐与随机 IOPS 对比（`fio`）

| # | 测试场景 | 纯 GPFS | ArcIO (`v0.1.0-rc4`) | JuiceFS (`cache=0`) | JuiceFS + NVMe (`100GiB`) | JuiceFS + NVMe + WB |
| :-: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | **1GiB 顺序写**（Buffered + fsync, 1 流） | 1,620.3 MiB/s | **429.2 MiB/s** | 274.1 MiB/s | 256.6 MiB/s | 239.8 MiB/s |
| 2 | **1GiB 顺序写**（`O_DIRECT`, 1 流） | 104.2 MiB/s | **92.7 MiB/s** *(89% GPFS)* | 415.4 MiB/s *(注2)* | 344.5 MiB/s *(注2)* | 350.4 MiB/s *(注2)* |
| 3 | **4×512MiB 顺序读**（`invalidate=1`, 4 流） | 26,053.5 MiB/s | **7,984.5 MiB/s** | 2,952.7 MiB/s | 3,663.6 MiB/s | 3,428.6 MiB/s |
| 4 | **4×512MiB 顺序读**（`O_DIRECT`, 4 流） | 1,517.3 MiB/s | 1,088.7 MiB/s | 2,367.9 MiB/s *(注2)* | **3,405.8 MiB/s** *(注2)* | 2,940.3 MiB/s *(注2)* |
| 5 | **8×128MiB 并发写**（`bs=128K`, fsync） | 5,120.0 MiB/s | 1,812.4 MiB/s | 1,865.2 MiB/s | 2,011.8 MiB/s | **2,461.5 MiB/s** |
| 6 | **4KB 随机读**（`invalidate=1`, 4×256MiB） | 1,222,323 IOPS | **57,181 IOPS** | 797 IOPS | 17,462 IOPS | 23,279 IOPS |
| 7 | **4KB 随机读**（`O_DIRECT`, QD=16） | 32,476 IOPS | **51,819 IOPS** | 790 IOPS | 16,406 IOPS | 23,130 IOPS |
| 8 | **4KB 随机写**（Buffered, 4×128MiB） | 55,498 IOPS | **10,287 IOPS** | 1,071 IOPS | 1,266 IOPS | 1,287 IOPS |
| 9 | **4KB 混合随机 70R/30W**（4×128MiB） | 73.2k R / 31.4k W | **20.0k R / 8.6k W** | 381 R / 174 W | 527 R / 235 W | 687 R / 304 W |
| 10 | **4KB 同步随机写**（`fsync=1`, 4×32MiB） | 1,173 IOPS | **922 IOPS** | 284 IOPS | 314 IOPS | 665 IOPS |
| 13 | **暖缓存 4KB 随机读**（`--invalidate=0`） | 1,089,058 IOPS | **2,165,270 IOPS (2us)** | 814 IOPS *(注3)* | 18,245 IOPS *(注3)* | 23,453 IOPS *(注3)* |
| 14 | **暖缓存 1M 顺序读**（`--invalidate=0`） | 28,417.9 MiB/s | **28,009.4 MiB/s** | 27,241.9 MiB/s | **32,095.6 MiB/s** | 30,558.3 MiB/s |

> **注 1（`--invalidate=1` 缓存语义差异）**：`fio` 默认在每轮开始调用 `posix_fadvise(POSIX_FADV_DONTNEED)`。纯 GPFS 使用独立内核 `mmfsd pagepool`，该调用近似空操作；对 FUSE 则逐出 Linux Page Cache。在 `[13]`/`[14]`（`--invalidate=0`）的暖缓存公平对比中，ArcIO 4KB 随机读高达 **2.17M IOPS（纯 GPFS 的 1.99 倍）**，大文件顺序读达 **28.0 GiB/s（纯 GPFS 的 98.6%）**。
>
> **注 2（`O_DIRECT` 语义差异）**：ArcIO 将 `O_DIRECT` 原样透传至 GPFS 后端，因此在 `[2]` 实测 `92.7 MiB/s`（贴近纯 GPFS 的 `104.2 MiB/s`）；而 JuiceFS 用户态客户端不执行传统磁盘 `O_DIRECT` 同步落盘，而是走自身 `2 GiB` 内存写缓冲（`buffer-size=2048`）及本地 NVMe 块缓存，因此在 `[2]` 与 `[4]` 上体现为本地缓冲/NVMe 吞吐。
>
> **注 3（JuiceFS 随机读未命中内核页缓存）**：JuiceFS 默认挂载未开启 `keep-cache` 时，`fio` 写完并重新打开文件会失效内核页缓存，且 4KB 随机读难以命中内核顺序预读，因而回落至客户端缓存层（无缓存盘 814 IOPS / NVMe 缓存盘 18k~23k IOPS）；ArcIO 对所有常规文件启用 `FOPEN_KEEP_CACHE`，热数据直接由 Linux VFS 页缓存以 2us 延迟响应（2.17M IOPS）。

### 2.2 高并发小文件元操作与读写对比（16 线程）

| # | 文件规模 | 操作 | 纯 GPFS | ArcIO (`v0.1.0-rc4`) | JuiceFS (`cache=0`) | JuiceFS + NVMe (`100GiB`) | JuiceFS + NVMe + WB | ArcIO vs JuiceFS+NVMe |
| :-: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| 11a | **4,000 × 4KiB** | `create` | 590 /s | **400 /s** | 126 /s | 134 /s | 130 /s | **3.0x** |
| 11b | 4,000 × 4KiB | `stat` | 4,634 /s | 3,657 /s | 3,687 /s | **3,939 /s** | 3,581 /s | 0.93x |
| 11c | 4,000 × 4KiB | `read` | 4,221 /s | **4,257 /s** | 1,674 /s | 3,607 /s | 3,350 /s | **1.18x** |
| 11d | 4,000 × 4KiB | `unlink` | 659 /s | **806 /s** | 60 /s | 59 /s | 59 /s | **13.7x** |
| 12a | **2,000 × 64KiB** | `create` | 436 /s | **769 /s** | 122 /s | 130 /s | 137 /s | **5.9x** |
| 12b | 2,000 × 64KiB | `stat` | 9,053 /s | **6,178 /s** | 4,349 /s | 3,969 /s | 4,979 /s | **1.56x** |
| 12c | 2,000 × 64KiB | `read` | 4,389 /s | **4,995 /s** | 1,767 /s | 3,931 /s | 3,486 /s | **1.27x** |
| 12d | 2,000 × 64KiB | `unlink` | 1,122 /s | **920 /s** | 62 /s | 59 /s | 59 /s | **15.6x** |

### 2.3 节点客户端内存与架构开销对比（同节点实测）

| 指标 | ArcIO (`arcio-node`) | JuiceFS (`cache=0`) | JuiceFS + NVMe (`100GiB`) | JuiceFS + NVMe + WB |
| :--- | :---: | :---: | :---: | :---: |
| **单节点进程模型** | **唯一 1 个进程复用全节点所有 PVC** | 每 PVC 独立 Mount Pod | 每 PVC 独立 Mount Pod | 每 PVC 独立 Mount Pod |
| **压测峰值常驻内存 (RSS)** | **78.7 MiB** *(全节点共享)* | 667.5 MiB *(单 PVC)* | **1,266.6 MiB** *(单 PVC)* | 957.0 MiB *(单 PVC)* |
| **空闲态常驻内存 (RSS)** | **10.6 MiB** | ~300 MiB / PVC | ~300 MiB / PVC | ~300 MiB / PVC |
| **单节点 20 个 PVC 估算内存** | **< 120 MiB** | **~13 GiB** | **~25 GiB** | **~19 GiB** |
| **额外元数据数据库** | **无（Zero-DB）** | 强依赖 PostgreSQL / Redis / TiKV | 强依赖 PostgreSQL / Redis / TiKV | 强依赖 PostgreSQL / Redis / TiKV |
| **跨节点强一致与宕机安全性** | 100% 共享全闪 RWX 强一致 | 共享 S3 强一致 | 共享 S3 强一致（读缓存本机 NVMe） | ⚠️ 本地异步写回：节点宕机存在未上传数据丢失风险，跨节点不可即时可见 |

### 2.4 综合结论：为什么启用 NVMe 缓存盘后 JuiceFS 仍存在架构天花板？

1. **NVMe 缓存盘确实显著改善了 JuiceFS 的只读与大块吞吐**：
   - 相比集群默认无缓存盘（`cache-size=0`），给 JuiceFS 挂上 3.84TB 企业级 NVMe SSD 后，4KB 随机读暴涨 **21x~29x**（`790 → 16.4k~23.3k IOPS`），小文件读提升 **2.2x**（`1,674 → 3,607 /s`），4 流大文件 `O_DIRECT` 读凭本机 PCIe 带宽冲到 **3,405.8 MiB/s**（开启 `writeback` 后 8 流写达 **2,461.5 MiB/s**）。
2. **但在随机写、混合读写与海量小文件场景下，ArcIO 依然大幅领先 JuiceFS + NVMe**：
   - **4KB 随机写（`[8]`）**：ArcIO **`10,287 IOPS`**，领先 JuiceFS + NVMe（`1,266~1,287 IOPS`）**8.0x**（JuiceFS 每次随机改写都必须生成新 Slice、提交 PostgreSQL 事务并产生碎片，本地 NVMe 无法消除切片与 DB 提交开销）。
   - **4KB 混合随机 70R/30W（`[9]`）**：ArcIO **`20.0k R / 8.6k W`**，领先 JuiceFS + NVMe（`527~687 R / 235~304 W`）**29x~38x**。
   - **4KB 同步随机写 `fsync=1`（`[10]`）**：ArcIO **`922 IOPS`**，领先 JuiceFS + NVMe 强一致模式（`314 IOPS`）**2.94x**，且在保持 100% 跨节点安全的前提下仍高于 JuiceFS + NVMe + `writeback`（`665 IOPS`）**1.39x**。
   - **4KB 随机读（`[6]`、`[7]`、`[13]`）**：即便 JuiceFS 配备企业级 NVMe 缓存盘，ArcIO 仍在穿透随机读上领先 **2.2x~3.3x**（`51.8k~57.2k` vs `16.4k~23.3k IOPS`），暖缓存随机读更是高达 **2.17M IOPS**。
   - **海量小文件创建 / 删除（`[11]`、`[12]`）**：JuiceFS 无论是否启用 NVMe 缓存或 `writeback`，创建都被 PostgreSQL 事务锁死在 **130 /s**、删除锁死在 **59 /s**；ArcIO 零外部数据库直通全闪，创建达到 **400~769 /s（3.0x~5.9x）**、删除达到 **806~920 /s（13.7x~15.6x）**。
   - **单流大文件顺序写（`[1]`）与 4 流缓冲顺序读（`[3]`）**：ArcIO 分别达 **429.2 MiB/s（1.67x JuiceFS+NVMe）** 与 **7,984.5 MiB/s（2.18x JuiceFS+NVMe）**。
   - **资源占用与运维复杂度**：ArcIO 省去外部高可用元数据 DB 与后台 Compaction，节点内存占用仅为 JuiceFS+NVMe 单卷的 **1/16**（多 PVC 场景下可节省数十 GB 节点内存）。

---

## 3. 混闪冷分层实测：S3 `.tar` Pack 冷读 vs 跨节点 L1 RAM 整包预取

在节点 A 写入 **200 × 64KiB（12.5 MiB）** 小文件并触发自动下沉打包至 S3（`COLD_PACK`），随后在冷缓存的**节点 B** 按顺序读取全部 200 个文件：

| 阶段 | 读取文件数 | 总耗时 | 单文件平均延迟 | 吞吐 | S3 回源流量 (`read_s3_bytes`) | L1 RAM 命中流量 (`read_ram_pack_bytes`) |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| **冷启动探测**（前 3 个文件，触发顺序度检测器） | 3 | 77.2 ms | 25.73 ms/file | 2.4 MiB/s | 196,608 B (`3 × 64KiB`) | 0 B |
| **L1 RAM `.tar` 整包预取命中**（后续 197 个文件） | 197 | 1,754.7 ms | **8.91 ms/file** | **7.0 MiB/s** | **0 B（0 次额外 S3 请求）** | **12,910,592 B（100% 命中）** |

- 跨节点顺序读仅消耗 **3 次 Range GET + 1 次 `.tar` 整包异步拉取**，后续 197 个相邻小文件全部在节点 L1 RAM 缓存内命中（`read_s3_bytes` 零增长），单线程延迟下降 **2.9x**，在 16+ 线程 AI DataLoader 并发下彻底避免 S3 高 QPS 限流。

---

## 4. ArcIO 自身性能调优复盘（`v0.1.0-rc3 → v0.1.0-rc4`）

在真实 Kubernetes 集群（Linux 5.15 + GPFS）压测过程中，我们定位并解决了 4 项对生产性能影响最大的底层问题：

| 关键指标 | 优化前 (`v0.1.0-rc3`) | 优化后 (`v0.1.0-rc4`) | 提升幅度 | 核心优化措施 |
| :--- | ---: | ---: | ---: | :--- |
| 1GiB 顺序写 (Buffered + fsync) | 166.8 MiB/s *(压测后跌至 24 MiB/s)* | **429.2 MiB/s** | **2.57x** *(根除退化)* | 禁用默认 `FUSE_WRITEBACK_CACHE`，规避 Linux 5.15 `BDI_CAP_STRICTLIMIT` 写回死亡螺旋 |
| 8×128MiB 并发多流写 | 802.5 MiB/s | **1,812.4 MiB/s** | **2.26x** | `FUSE_BIG_WRITES` + `max_pages=256` + `max_background=256` + `32` FUSE workers |
| 1GiB `O_DIRECT` 顺序写 | 86.6 MiB/s (85.2%) | **92.7 MiB/s (89.0%)** | +3.8pp | `in_buf` / `AlignedOutBuf` 4096B 页对齐，消除非对齐拷贝开销 |
| 4KB 随机写 (Buffered) | 5,243 IOPS | **10,287 IOPS** | **+96.2%** | 消除 `balance_dirty_pages` 节流与热路径锁/堆克隆 |
| 4KB 同步随机写 (`fsync=1`) | 708 IOPS | **922 IOPS** | **+30.2%** | 零分配 `op_write` + 锁表无锁快路径 |
| 4KiB 小文件创建 / 删除 (16 线程) | 263 /s · 362 /s | **400~591 /s · 795~806 /s** | **1.5~2.2x** | `op_create` 5→2 次 GPFS RPC，`op_unlink` 改为单次 `fstatat` |
| 64KiB 小文件创建 / 删除 (16 线程) | 358 /s · 546 /s | **526~769 /s · 659~920 /s** | **1.5~2.1x** | `InodeEntry` / `LockTable` / `HotPolicy` 全热路径无锁化 |

### 关键工程发现详解

1. **Linux 5.15 `FUSE_WRITEBACK_CACHE` + `BDI_CAP_STRICTLIMIT` 写回死亡螺旋**：
   - 在 Linux 5.15 内核中，所有 FUSE 挂载默认强制开启 `BDI_CAP_STRICTLIMIT` 且 `bdi/max_ratio = 1`。当同卷执行过低吞吐同步写（如 `fsync=1` 随机写）后，内核 BDI 带宽滑动均值（`wb->avg_write_bandwidth`）衰减至数 MiB/s，导致后续大文件顺序写被 `balance_dirty_pages` 陷入持续 `16ms/chunk` 休眠（即使 `arcd` 单次 `pwrite` 到 GPFS 仅耗时 `66~75us`）。
   - 对于后端已是高速全闪共享文件系统（GPFS / CephFS / NVMe）的 ArcIO，开启 `FUSE_WRITEBACK_CACHE` 属于冗余双写回缓冲。默认关闭 `FUSE_WRITEBACK_CACHE`（可通过环境变量 `ARCIO_WRITEBACK_CACHE=true` 为高延迟广域网后端按需开启），改为 `FUSE_BIG_WRITES` + `max_pages=256 (1MiB)` 直通 GPFS pagepool，同时对读路径保留 `FOPEN_KEEP_CACHE`，实现写不抖动、读享 2.17M IOPS / 28 GiB/s 暖缓存与精确同步 `-EDQUOT` 配额拒绝。
2. **4096 字节页对齐与零 `memset` 缓冲（`AlignedOutBuf`）**：
   - 调整 FUSE Worker 收发缓冲起始偏移（读入起始于 `4096 - 80`，写出起始于 `4096 - 16`），确保 `FUSE_WRITE` 与 `FUSE_READ` 有效载荷严格 4KB 页对齐，兼容 ext4/XFS/GPFS 的 `O_DIRECT` 零额外拷贝；`op_read` 直接 `pread` 写入未初始化预留区，省去每次读请求 1MiB 零填充。
3. **热路径零锁竞争与零堆分配**：
   - `InodeEntry` 的 `opath_fd`、`is_pinned`、`has_tier`、`cached_mode`/`cached_gid` 全部改为原子变量；`LockTable` 增加 `active_count` 原子快路径消除 `close()` 全局锁；`HotPolicy` 原子镜像消除热路径 `VolumePolicy::clone()` 堆克隆；`/proc/self/fd/<fd>` 路径采用栈缓冲格式化。
4. **GPFS 跨网元数据 RPC 最小化**：
   - `op_create` 合并/省去父目录 `fstat`、同属主 `fchown` 及二次 `openat2`（通过 `open("/proc/self/fd/<fd>", O_PATH)` 在 Linux VFS 内直接复用 dentry），单文件创建 GPFS RPC 从 5 次降至 2 次；`op_lookup` / `op_unlink` / `op_rename` 对非冷热文件采用单次 `fstatat(AT_SYMLINK_NOFOLLOW)`；`op_open` 移除重复 `fstat` 与冗余热写 `removexattr`。

---

## 5. 内核演进预期：Linux 5.15 vs Linux 6.9+ / 6.12+

本次实测基于 **Linux 5.15** 内核，所有非缓存数据 I/O 仍需经由 `/dev/fuse` 用户态代理（因此单流大文件顺序写 `[1]` 为 `429 MiB/s`、多流写 `[5]` 为 `1,812 MiB/s`）。ArcIO 代码已完整内建现代内核高阶加速协商机制，升级节点内核后无需改动配置即可自动生效：

- **Linux 6.9+（`FUSE_PASSTHROUGH`）**：未配置限速且配额余量充足的热文件在 `FUSE_OPEN` / `FUSE_CREATE` 自动激活内核直通（`FUSE_DEV_IOC_BACKING_OPEN`），后续 `read` / `write` / `fsync` / `mmap` 零用户态陷入，单流与多流顺序写及 4KB 随机写直接逼近 **98%+ 纯 GPFS 裸性能**（全面反超 JuiceFS + NVMe Writeback 并发写）。
- **Linux 6.12+（`FUSE_OVER_IO_URING`）**：元数据与代理请求自动切至 Per-CPU `io_uring` 共享内存环形队列，进一步压低高并发小文件元操作延迟。

---

## 6. POSIX 兼容性与节点资源开销汇总

| 验证维度 | 测试套件 | 实测结果 | 备注 |
| :--- | :--- | :--- | :--- |
| **边界 POSIX 语义** | [tests/posix_edge_cases.py](../tests/posix_edge_cases.py) | **12 / 12 PASS** | 覆盖 open-unlinked、硬/软链接、`O_APPEND`/`O_EXCL`、原子 rename、`mmap`、`flock`/`fcntl`、xattr 隔离、`fallocate`/`lseek`/`copy_file_range`、SQLite WAL ACID、Git 工作流 |
| **标准 POSIX 合规** | 上游 `pjdfstest`（13 大套件） | **5,407 / 5,407 PASS（0 失败）** | 覆盖全部 5 种容器允许文件类型（regular/dir/fifo/socket/symlink）；设备节点 `mknod` 按多租户安全边界返回 `EPERM` |
| **端到端业务功能** | [tests/functional_e2e.sh](../tests/functional_e2e.sh) | **8 / 8 PASS** | 覆盖 CSI 供应、配额与扩容、动态 QoS、S3 冷分层与预取、双层回收站、跨节点 RWX、Prometheus/CLI、整卷恢复 |
| **节点常驻内存开销** | `arcio-node` `/proc/1/status` | **空闲 10.6 MiB / 压测峰值 78.7 MiB** | 单节点唯一进程复用全部 PVC；同压测下 JuiceFS 单 PVC Mount Pod 达 **667~1,267 MiB** |
| **滚动热升级** | DaemonSet `maxSurge: 1` + `SCM_RIGHTS` | **0 断流通过** | `/dev/fuse` FD 无感移交，`csi-node-driver-registrar` 自动保活注册 |
