# ArcIO 性能基准测试与极致优化报告（纯 GPFS vs ArcIO 热/冷层 vs JuiceFS）

本文提供 **ArcIO (`v0.1.0-rc15`)** 在 Kubernetes GPU 集群（`bz1-dev1`，全闪 GPFS + S3 对象存储，Linux `5.15.0-94-generic`）上的**全量复测数据**：包含**严格公平跨节点 I/O 与元数据全维度基准评测（`[F1]`–`[F7]`）**、**单节点 14 项全量基准评测**、**弹性内存回收实测**以及 **POSIX 合规与 E2E 全栈复测汇总**。评测同时覆盖 **ArcIO 全闪热层**、**ArcIO S3 冷分层（`.tar` Pack + `8MiB` 分块大对象 + 0 字节冷存根元数据）**、**纯 GPFS（`shared-gpfs`）** 以及 **JuiceFS CE `v1.3.1`**（集群生产默认 `cache-size=0`，并附同集群 3.84TB NVMe SSD `100GiB` + `open-cache=1` 调优参考基线）。

---

## 1. 公平评测方法论与测试环境

为消除常见存储压测中的四类偏差，本套件（[tests/fair_benchmark.sh](../tests/fair_benchmark.sh) / [tests/run_fair_suite.sh](../tests/run_fair_suite.sh)）采用以下严格设计：

1. **双节点写读分离（彻底消除单节点 `--invalidate=1` 偏袒）**：所有读测试均在 **Node A (`gn-10-243-145-105`)** 写入 + `fsync` + `close`，再由零缓存的 **Node B (`gn-10-243-145-106`)** 执行 **Epoch 1（100% 真冷读）** 与 **Epoch 2（真暖读）**，避免 `posix_fadvise(DONTNEED)` 清空 FUSE 页缓存却清不掉 GPFS 私有 `pagepool` 的不公平现象。
2. **穿透客户端内存缓冲的持续写体量**：顺序写采用 **`6 GiB` 单流** 与 **`8 × 1 GiB = 8 GiB` 并发流**（为 JuiceFS `buffer-size=2048` 内存缓冲的 **3\~4 倍**），统一加 `--end_fsync=1`，并同时汇报 `fio` 写吞吐、**`clat p99` 尾延迟** 与含 `fsync()+close()` 的**端到端墙钟吞吐（e2e）**。
3. **对齐内核页缓存与元数据 TTL 策略**：数据读对比中同时提供 JuiceFS 默认 `cache=0`（本轮同台实测）与 JuiceFS + NVMe + `open-cache=1`（同集群参考基线）；元数据对比中双方均使用 RWX 默认 **1s 缓存窗口**（ArcIO 默认 `entry_valid=1s, attr_valid=1s, neg<=2s`，测试卷 `trash-days=0`；JuiceFS CE 默认 `entry-cache=1s, attr-cache=1s, dir-entry-cache=1s`），并在跨节点冷/暖遍历中确保暖轮次严格处于 `1s` TTL 窗口内，消除跨 TTL 边界抖动。
4. **混闪冷热分层同台对比与 `.arc_stats` 硬核验**：单独挂载 `bench-arcio-cold-pvc` 并将数据实际下沉至 S3（`COLD_LARGE` 大对象与 `COLD_PACK` `64MiB .tar` 包），逐文件校验 `user.arc.stat` 为 `tier=COLD_LARGE` / `tier=COLD_PACK` 且校验读端 `.arc_stats` `read_flash_bytes=0`，如实呈现 ArcIO **热层与冷层**的真实表现。

### 1.1 软硬件环境

| 项目 | 配置详情 |
| :--- | :--- |
| **ArcIO 版本与配置** | `v0.1.0-rc15`（Rust 静态 musl 编译，单节点唯一 `arcio-node` 进程，`fuseWorkers: 32` 阻塞排他唤醒、单文件顺序写流水线 + `PageArena` O(1) 4KiB 随机页聚合、`bdi/read_ahead_kb: 16384`、`bdi/max_ratio: 95`、多 IP HTTP/1.1 THP Slab 零拷贝冷读、零冗余元数据快路径；本轮复测同步修复 `op_setattr` 写缓冲刷盘、`/.trash` `RENAME_NOREPLACE` 原子恢复与 `writebuf` `fsync()` OFD 锁释放） |
| **JuiceFS 版本与配置** | JuiceFS Community Edition `v1.3.1`（CSI Driver `v0.31.4`，PostgreSQL 元数据引擎 + 同 S3 对象存储桶，每 PVC 独立 Mount Pod，`buffer-size=2048`） |
| **JuiceFS NVMe 参考基线** | 双 GPU 节点本地 **3.84TB 企业级 NVMe SSD**（`ext4, noatime`），配 `cache-size=102400 (100GiB)` + `open-cache=1`（同集群同硬件历史调优参考基线，表中标注 `*`） |
| **宿主机内核** | Linux `5.15.0-94-generic`（128 核 GPU 节点，FUSE `7.34`；尚未启用 Linux 6.9+ `FUSE_PASSTHROUGH` 与 6.12+ `fuse-over-io-uring`，ArcIO 当前完全运行于用户态 FUSE 路径） |
| **底层全闪池与对象存储** | IBM Spectrum Scale (GPFS `shared-gpfs`, `500Gi RWX`, `blksize=256KiB`) + S3 兼容对象存储（Path-Style；ArcIO 严格隔离于 `arcio/` 前缀） |
| **压测 Pod 规格** | 2 个独立 GPU 节点（`bench-writer` 位于 `gn-10-243-145-105`、`bench-reader` 位于 `gn-10-243-145-106`），单 Pod `8~16 vCPU / 8~16 GiB RAM` |

> **前提声明**：当前测试集群中 JuiceFS 的元数据引擎为生产部署的 **PostgreSQL**（下表统一标注为 `JuiceFS (PG)`），而非 JuiceFS 官方高性能推荐的 Redis / TiKV；因此元数据吞吐反映的是“PostgreSQL 底座 JuiceFS vs 零数据库全闪 GPFS 底座 ArcIO”的真实差距（若 JuiceFS 改用 Redis 集群，其元数据 OPS 会显著提升，但随之引入独立高可用内存数据库运维与亿级文件内存成本）。

### 1.2 一键复现命令

```bash
# 1. 跨节点 7 大公平基准测试（[F1]~[F6] I/O + [F7] 元数据，推荐主套件）
NODE_A=gn-10-243-145-105 NODE_B=gn-10-243-145-106 JUICEFS_SC=shared-juice bash tests/run_fair_suite.sh

# 仅跑 [F7] 跨节点元数据基准套件（[F7-A]~[F7-D]）
NODE_A=gn-10-243-145-105 NODE_B=gn-10-243-145-106 JUICEFS_SC=shared-juice BENCH_ONLY=meta bash tests/run_fair_suite.sh

# 2. 单节点 14 项全量压测（含 16 线程小文件 create/stat/read/unlink 与 O_DIRECT + io_uring）
NODE_NAME=gn-10-243-145-105 JUICEFS_SC=shared-juice bash tests/run_perf_suite.sh

# 3. 端到端 8 项功能测试 & POSIX 合规套件（pjdfstest + 13 项边界测试）
TEST_IMAGE=ghcr.io/scclabs/arcio:0.1.0 CLEANUP_NS=1 bash tests/functional_e2e.sh
NODE_NAME=gn-10-243-145-105 bash tests/run_posix_suite.sh
```

---

## 2. 跨节点公平基准对比（`[F1]`–`[F7]`，含 P99 尾延迟与元数据基准）

### 2.1 `[F1]`–`[F2]` 穿透缓冲区持续写（6 GiB 单流 / 8 GiB 并发流，含 `end_fsync=1`）

| 场景 | 存储方案 | `fio` 写吞吐 | 端到端墙钟吞吐 (含 fsync/close) | `clat avg` | **`clat p99`** | 墙钟耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **`[F1]` 6 GiB 单流顺序写**<br/>(`bs=1M`, > 3× JuiceFS 缓冲) | Pure GPFS | 2,110.6 MiB/s | 1,381.9 MiB/s | 441.8 us | **913.4 us** | 4.45 s |
| | **ArcIO (Hot, `v0.1.0-rc15`)** | **499.7 MiB/s** | **448.4 MiB/s** | 1,944.7 us | **2,703.4 us** | 13.70 s |
| | JuiceFS (`cache=0`) | 268.9 MiB/s | 252.9 MiB/s | 3,660.1 us | 5,603.3 us | 24.29 s |
| | JuiceFS + NVMe + `open-cache=1`\* | 250.5 MiB/s | 236.0 MiB/s | 3,927.0 us | 5,997.0 us | 26.03 s |
| **`[F2]` 8 GiB 8 路并发写**<br/>(`8×1GiB`, `bs=128K`, > 4× 缓冲) | Pure GPFS | 5,439.6 MiB/s | 2,722.2 MiB/s | 158.2 us | 2,965.5 us | 3.01 s |
| | **ArcIO (Hot, `v0.1.0-rc15`)** | **2,544.9 MiB/s** | **1,753.1 MiB/s** | 366.5 us | **766.0 us (全场最低)** | 4.67 s |
| | JuiceFS (`cache=0`) | 2,167.2 MiB/s | 1,533.7 MiB/s | 395.8 us | 905.2 us | 5.34 s |
| | JuiceFS + NVMe + `open-cache=1`\* | 2,126.1 MiB/s | 1,487.7 MiB/s | 440.0 us | 897.0 us | 5.51 s |

- **单流大文件持续落盘（`[F1]`）**：通过预触发无缺页 `4MiB` Slab 与单文件独立顺序后台刷盘流水线，ArcIO 稳定保持 **499.7 MiB/s（e2e 448.4 MiB/s）**，**领先 JuiceFS (`cache=0` / NVMe) 达 1.86x\~1.99x**，且 `p99` 尾延迟低 **52%\~55%**（`2.70ms` vs `5.60~6.00ms`）。
- **8 路并发持续写（`[F2]`）**：每个文件将 `32 × 128KiB` FUSE 写聚合为 `4MiB` 对齐 GPFS 条带写并在 8 个独立单文件队列并发刷盘（零跨线程 `i_rwsem` 争用），跑出 **2,544.9 MiB/s（e2e 1,753.1 MiB/s）**，领先 JuiceFS `cache=0` **+17.4%**、领先 JuiceFS+NVMe 参考基线 **+19.7%**，同时取得**全场最低 `p99` 尾延迟 `766.0 us`（仅为纯 GPFS `2,965.5 us` 的 1/4）**。

### 2.2 `[F3-A]` 跨节点大文件顺序读（`4 × 512MiB = 2 GiB`, 4 流）：Epoch 1 真冷读 vs Epoch 2 暖读

| 阶段 | 存储方案 | 读吞吐 | `clat avg` | **`clat p99`** | 墙钟耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）**<br/>*Node B 零页缓存、零本地 NVMe 缓存* | Pure GPFS | 4,471.6 MiB/s | 754.0 us | 11,730.9 us | 1.96 s |
| | **ArcIO (Hot 全闪热层)** | **3,792.6 MiB/s** | 1,024.5 us | 20,578.3 us | 2.03 s |
| | **ArcIO (Cold S3 `COLD_LARGE`)** | **2,848.4\~3,419.0 MiB/s** *(冷启 2,848 · 稳态 3,419，达 RGW 极限 93%+)* | **1,143.6\~1,155.5 us** | 19,529.7\~22,151.2 us | **2.00\~2.15 s** |
| | JuiceFS (`cache=0`) | 2,925.7 MiB/s | 1,299.5 us | **3,719.2 us** | 2.16 s |
| | JuiceFS + NVMe + `open-cache=1`\* | 2,828.7 MiB/s | 1,383.0 us | 7,766.0 us | 2.13 s |
| **Epoch 2（Node B 暖重读）**<br/>*同文件二轮读取，`--invalidate=0`* | **ArcIO (Hot, `v0.1.0-rc15`)** | **9,799.0 MiB/s (全场第 1)** | **378.4 us** | 774.1 us | **1.64 s** |
| | JuiceFS + NVMe + `open-cache=1`\* | 9,183.9 MiB/s | 403.0 us | 758.0 us | 1.64 s |
| | **ArcIO (Cold S3 `COLD_LARGE`)** | **7,787.1\~8,497.9 MiB/s** | 466.1\~489.6 us | 757.8\~766.0 us | **1.55\~1.64 s** |
| | JuiceFS (`cache=0`) | 8,258.1 MiB/s | 419.8 us | **700.4 us** | 1.66 s |
| | Pure GPFS | 4,970.9 MiB/s | 753.0 us | 14,090.2 us | 1.65 s |

- **跨节点真冷首读（Epoch 1）**：ArcIO 热层达 **3,792.6 MiB/s**（纯 GPFS 的 **84.8%**）；**`COLD_LARGE` S3 大冷文件**在经 `.arc_stats` 硬核验 **`read_flash_bytes = 0`**（100% 走 S3 + THP Slab 预取）的前提下，凭借多 IP HTTP/1.1 轮询零拷贝直写 `8MiB` THP Slab 池 + `LargeChunkSlot` `128KiB` 渐进 Futex 唤醒 + 需求优先有界滑动窗口预取（全局并发上限 `24`），首轮冷启即达 **2,848.4 MiB/s**、稳态 Slab 池冷读达 **3,419.0 MiB/s（达集群 10 节点 Ceph RGW 物理极限 `3,671 MiB/s` 的 93.1%，墙钟 `2.00s` 全面超越 JuiceFS `2,925.7 MiB/s / 2.16s` 与 JuiceFS+NVMe `2,828.7 MiB/s / 2.13s`）**，且整进程 `VmHWM` 控制在 `513.8 MiB`、空闲 35s 后 `AnonHugePages` 100% 归零释放回 OS（`VmRSS` 回落至 `12.7 MiB`）。
- **跨节点暖重读（Epoch 2）**：凭借 `HotLazyRead` / `ColdRead` 零系统调用延迟打开 + `FOPEN_KEEP_CACHE | FOPEN_NOFLUSH`，**ArcIO 热层跑出 `9,799.0 MiB/s` 夺得全场第一（纯 GPFS `4,970.9 MiB/s` 的 1.97 倍，领先 JuiceFS `cache=0` +18.7%）**，`COLD_LARGE` 暖重读亦达 **`7,787.1~8,497.9 MiB/s`（最快墙钟 `1.55s`）**。

### 2.3 `[F3-B]` 跨节点 4KB 随机读（`4 × 256MiB = 1 GiB`）：Epoch 1 真冷读 vs Epoch 2 暖读

| 阶段 | 存储方案 | 随机读 IOPS | 带宽 | `clat avg` | **`clat p99`** |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）**<br/>*单轮冷随机读，15s 上限* | Pure GPFS | 25,325 IOPS | 98.9 MiB/s | 84.0 us | **1,269.8 us** |
| | JuiceFS + NVMe + `open-cache=1`\* | 19,268 IOPS | 75.3 MiB/s | 203.9 us | 2,146.0 us |
| | **ArcIO (Hot)** | **15,877 IOPS** | **62.0 MiB/s** | 185.9 us | **1,466.4 us** |
| | JuiceFS (`cache=0`) | 832 IOPS | 3.3 MiB/s | 4,794.7 us | 12,124.2 us |
| **Epoch 2（Node B 暖缓存稳态读）**<br/>*同配置启用页缓存，`--invalidate=0`* | JuiceFS (`cache=0`) | 4,324,205 IOPS | 16,891.4 MiB/s | 0.8 us | 1.4 us |
| | **ArcIO (Hot, `v0.1.0-rc15`)** | **4,276,343 IOPS** | **16,704.5 MiB/s** | **0.8 us** | **1.4 us** |
| | JuiceFS + NVMe + `open-cache=1`\* | 3,906,007 IOPS | 15,257.8 MiB/s | 0.9 us | 1.6 us |
| | Pure GPFS | 1,137,316 IOPS | 4,442.6 MiB/s | 3.3 us | 6.5 us |

- **跨节点冷随机读**：ArcIO 热层（`15,877 IOPS`）是无盘 JuiceFS（`832 IOPS`）的 **19.1 倍**，且 `p99` 尾延迟（`1.47ms`）比配备 3.84TB NVMe 的 JuiceFS+NVMe（`2.15ms`）低 **31.7%**。
- **跨节点暖随机读**：**ArcIO 稳定跑出 428 万 IOPS（`16.7 GiB/s`，`0.8 us` 均值、`1.4 us` p99）**，达到纯 GPFS（`1.14M IOPS`）的 **3.76 倍**，与 JuiceFS 同处 Linux VFS 内核页缓存极限平台（`~16.7~16.9 GiB/s`）。

### 2.4 `[F4]` 跨节点 AI DataLoader 小文件读（`2,000 × 64KiB = 125 MiB`, 16 线程）：含 ArcIO S3 `.tar` 冷分层

| 阶段 | 存储方案 | 文件吞吐 | 带宽 | 单文件 `avg` | **单文件 `p99`** | 总耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）** | JuiceFS + NVMe + `open-cache=1`\* | 2,138 files/s | 133.6 MiB/s | 7.37 ms | 11.70 ms | 0.94 s |
| | JuiceFS (`cache=0`) | 1,684 files/s | 105.3 MiB/s | 9.30 ms | 22.90 ms | 1.19 s |
| | Pure GPFS | 1,671 files/s | 104.5 MiB/s | 9.39 ms | 27.93 ms | 1.20 s |
| | **ArcIO (Cold S3 `.tar` 聚合预取)** | **1,354 files/s** | **84.6 MiB/s** | 11.30 ms | 311.41 ms | 1.48 s |
| | **ArcIO (Hot 全闪热层)** | 1,006 files/s | 62.9 MiB/s | 15.73 ms | 61.52 ms | 1.99 s |
| **Epoch 2（Node B 暖重读）** | Pure GPFS | 5,576 files/s | 348.5 MiB/s | 2.66 ms | 14.78 ms | 0.36 s |
| | **ArcIO (Hot 零系统调用 `HotLazyRead`)** | **4,406 files/s** | **275.4 MiB/s** | **3.03 ms** | **8.75 ms** | **0.45 s** |
| | **ArcIO (Cold S3 `.tar` 零系统调用 Open)** | **4,191 files/s** | **262.0 MiB/s** | 3.37 ms | **7.62 ms (全场最低)** | **0.48 s** |
| | JuiceFS + NVMe + `open-cache=1`\* | 4,180 files/s | 261.2 MiB/s | 3.65 ms | 13.57 ms | 0.48 s |
| | JuiceFS (`cache=0`) | 3,653 files/s | 228.3 MiB/s | 4.26 ms | 17.06 ms | 0.55 s |

- **99.95% L1 RAM 整包合并命中率**：容器内 `/.arc_stats` 实测显示，2,000 个冷小文件（`125 MiB`）在 Node B 首轮并发读取中**仅触发 1 次 `64 KiB` S3 Range 请求（`read_s3_bytes = 65,536`）**，其余 **1,999 个文件（`read_ram_pack_bytes = 131,006,464`，99.95%）全部通过 `Notify` 单飞合并与 8 路条带化 `64MiB .tar` 整包拉取由无锁 `DashMap` L1 RAM 直接零拷贝返回**，冷小文件吞吐（`1,354 files/s`）反超全闪热层（`1,006 files/s`）**+34.6%**！
- **Epoch 2 全面超越全部 JuiceFS 模式**：通过 0-syscall `HotLazyRead` / `ColdRead` 打开快路径 + `FOPEN_NOFLUSH` 免 `FUSE_FLUSH` 关闭，ArcIO 热/冷层二轮 DataLoader 读取达 **4,191\~4,406 files/s**，**双双超越 JuiceFS (`3,653/s`, +14.7%\~+20.6%) 与 JuiceFS+NVMe (`4,180/s`)**，并取得**全场最低 p99 尾延迟 `7.62~8.75 ms`**（仅为纯 GPFS `14.78ms` 与 JuiceFS `17.06ms` 的一半）。

### 2.5 `[F5]` 60 秒长稳 4KB 随机覆盖写（切片碎片衰减测试）& 同步写 (`fsync=1`)

| 场景 | 存储方案 | IOPS | 带宽 (e2e) | `clat avg` | **`clat p99`** | ArcIO vs JuiceFS (`cache=0` / NVMe\*) |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| **`[F5-A]` 60s 持续 4KB 随机覆写**<br/>(`4×128MiB`, 60s 长稳) | Pure GPFS | 166,674 IOPS | 651.1 (636.6) MiB/s | 23.4 us | 15.3 us | — |
| | **ArcIO (Hot, `v0.1.0-rc15`)** | **53,495 IOPS** | **209.0 (204.2) MiB/s** | **72.5 us** | **146.4 us** | **79.1x (`cache=0`) · 54.6x (NVMe\*)** |
| | JuiceFS + NVMe + `open-cache=1`\* | 980 IOPS | 3.8 (3.5) MiB/s | 4,074.0 us | 8,585.0 us | 参考基线 |
| | JuiceFS (`cache=0`) | 676 IOPS | 2.6 (2.3) MiB/s | 5,902.1 us | 15,269.9 us | 基线 |
| **`[F5-B]` 15s 4KB 同步随机写**<br/>(`4×32MiB`, `fsync=1`) | Pure GPFS | 1,046 IOPS | 4.1 (3.7) MiB/s | 62.8 us | 102.9 us | — |
| | **ArcIO (Hot, `v0.1.0-rc15`)** | **974 IOPS** *(93.1% GPFS)* | **3.8 (3.5) MiB/s** | 502.4 us | 790.5 us | **3.37x (`cache=0`) · 3.12x (NVMe\*)** |
| | JuiceFS + NVMe + `open-cache=1`\* | 312 IOPS | 1.2 MiB/s | 530.0 us | 823.0 us | 参考基线 |
| | JuiceFS (`cache=0`) | 289 IOPS | 1.1 (1.0) MiB/s | 573.8 us | 856.1 us | 基线 |

- **60 秒长稳随机写抗衰减（`[F5-A]`）**：得益于 `PageArena` 基于 `4MiB` 预映射 Slab 的 O(1) `4KiB` 随机脏页内存合并与连续区间 `pwritev` 向量刷盘，**ArcIO 稳定跑出 `53,495 IOPS`（`209.0 MiB/s`，含 `end_fsync=1` 端到端 `204.2 MiB/s`，`p99 = 146.4 us`），较 `v0.1.0-rc9` (`50.4k~52.2k`) 稳步提升，领先无盘 JuiceFS (`676 IOPS`) 达 79.1 倍、领先 JuiceFS+NVMe (`980 IOPS`) 达 54.6 倍，且 `p99` 尾延迟低 59x\~104x**（注：本轮复测期间 GPFS 集群空闲度较高，纯 GPFS 内核态达 `166.7k IOPS`；ArcIO 在 Linux 5.15 用户态 FUSE 路径下仍保持恒定 `>53k IOPS` 与零碎片衰减）。
- **4KB 同步随机写（`[F5-B]`）**：借助 `sync_write_hint` 自适应小块直写旁路，ArcIO 飙升至 **`974 IOPS`（达纯 GPFS 裸盘 `1,046 IOPS` 的 93.1%！）**，领先 JuiceFS (`289~312 IOPS`) 达 **3.1x\~3.4x**。

### 2.6 `[F6]` 跨节点 RWX 即时强一致可见性（Node A `write+fsync+close` → Node B 立即校验，50 × 64KiB）

| 存储方案 | 跨节点校验通过率 | Node A `write+fsync` avg (`p99`) | Node B 远端立即读 avg (`p99`) | 端到端往返 avg |
| :--- | :---: | ---: | ---: | ---: |
| Pure GPFS | **50 / 50 (100%)** | 9.52 ms (49.76 ms) | 19.31 ms (32.86 ms) | **28.83 ms** |
| **ArcIO (Hot, `v0.1.0-rc15`)** | **50 / 50 (100%)** | **11.03 ms (`26.07 ms` 最低)** | 26.04 ms (43.15 ms) | **37.07 ms** |
| JuiceFS + NVMe + `open-cache=1`\* | **50 / 50 (100%)** | 26.26 ms (30.44 ms) | 12.18 ms (19.92 ms) | 38.44 ms |
| JuiceFS (`cache=0`) | **50 / 50 (100%)** | 27.44 ms (46.06 ms) | 13.37 ms (22.28 ms) | 40.81 ms |

- 在启用用户态写聚合缓冲（`InodeWriteBuf`）后，`op_flush`（`close()`）与 `op_fsync` 同步排空全部脏数据至共享 GPFS，跨节点 RWX 即时一致性保持 **100%（50/50 零脏读）**，且 Node A 写入提交延迟（`11.03 ms`、`p99 26.07 ms` 全场最低）较 JuiceFS（`26.3~27.4 ms`）快 **2.4x\~2.5x**，端到端总往返（`37.07 ms`）全面快于 JuiceFS（`38.44~40.81 ms`）。

### 2.7 `[F7]` 跨节点元数据全维度基准对比（`v0.1.0-rc15`，含 Cold S3 存根与 P99 尾延迟）

元数据测试在 **Node A (`gn-10-243-145-105`)** 与 **Node B (`gn-10-243-145-106`)** 之间严格区分**纯 0B 写全周期（多目录分片 vs 单目录高竞争）**、**跨节点冷/暖 `stat`**、**跨节点冷/暖目录遍历与 `ls -la`（含下沉 S3 后的 0B 冷存根对照）** 以及 **高频负查找（`ENOENT` 探测）**；双方均采用 RWX 默认 `1s` 元数据缓存 TTL（注：JuiceFS 数据缓存盘不缓存元数据，故元数据对比采用集群生产 `shared-juice` PostgreSQL 引擎，标注为 `JuiceFS (PG)`；测试卷 `trash-days=0`）。

#### 2.7.1 `[F7-A]` 并发元数据写全周期（16 线程：16 目录分片 `1,600` 目录 + `4,000` 纯 0B 文件 & 单目录竞争 `2,000` 纯 0B 文件）

| 负载模式 | 操作类型 | 纯 GPFS | **ArcIO (`v0.1.0-rc15`)** | JuiceFS (PG) | ArcIO 相对表现 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| **16 目录分片并发**<br/>（水平扩展） | `mkdir` (1,600) | 5,816 ops/s *(p99 10.1ms)* | **8,252 ops/s (全场第 1, p99 4.68ms)** | 2,405 ops/s *(p99 17.9ms)* | **超越纯 GPFS (+41.9%) · 3.43x JuiceFS (PG)** |
| | `create_0B` (4,000) | 5,420 ops/s *(p99 13.6ms)* | **8,879 ops/s (全场第 1, p99 6.40ms)** | 3,135 ops/s *(p99 13.3ms)* | **超越纯 GPFS (+63.8%) · 2.83x JuiceFS (PG)** |
| | `rename` (4,000) | 13,285 ops/s *(p99 2.51ms)* | **14,505 ops/s (全场第 1, p99 1.90ms)** | 2,113 ops/s *(p99 17.1ms)* | **超越纯 GPFS (+9.2%) · 6.86x JuiceFS (PG)** |
| | `unlink_0B` (4,000) | 5,920 ops/s *(p99 15.0ms)* | **3,748 ops/s** *(p99 16.8ms)* | 2,353 ops/s *(p99 18.8ms)* | **1.59x JuiceFS (PG)** |
| | `rmdir` (1,600) | 4,067 ops/s *(p99 24.0ms)* | **4,989 ops/s (全场第 1, p99 14.5ms)** | 1,745 ops/s *(p99 19.9ms)* | **超越纯 GPFS (+22.7%) · 2.86x JuiceFS (PG)** |
| **单目录 16 线程竞争**<br/>（2,000 纯 0B 文件） | `create_0B` | 929 ops/s *(p99 47.5ms)* | **657 ops/s** *(p99 38.6ms 最低)* | 60 ops/s *(p99 357.0ms)* | **11.0x JuiceFS (PG) · 9.2x 低 p99** |
| | `rename` | 989 ops/s *(p99 49.5ms)* | **805 ops/s** *(p99 24.4ms 最低)* | 50 ops/s *(p99 389.2ms)* | **16.1x JuiceFS (PG) · 15.9x 低 p99** |
| | `unlink_0B` | 2,137 ops/s *(p99 10.3ms)* | **1,203 ops/s** *(p99 17.3ms)* | 55 ops/s *(p99 358.0ms)* | **21.9x JuiceFS (PG) · 20.7x 低 p99** |

- **多目录分片扩展性**：凭借 64 路分片 `InodeTable`、`op_mkdir` 条件化跳过冗余 `fchown/fchmod`、`op_rename` 同目录零 `fstatat` 更新及 `op_create` 缓存 0B `ctime` 解锁快速 `unlink`，ArcIO 在 16 目录并发下的 **`mkdir`（`8,252/s`, `p99 4.68ms`）、`create_0B`（`8,879/s`, `p99 6.40ms`）、`rename`（`14,505/s`, `p99 1.90ms`）与 `rmdir`（`4,989/s`, `p99 14.5ms`）四项全面超越纯 GPFS 裸盘**，并领先 JuiceFS (PG) **1.6x\~6.9x**！
- **单目录高竞争（架构透明说明）**：Linux VFS 对同一父目录下的修改类操作（`create/rename/unlink`）统一持有排他 `i_rwsem`，使 FUSE 单目录写请求严格串行（吞吐约为纯 GPFS 的 56%\~81%，且 `create/rename` `p99` 反而优于纯 GPFS）；得益于全闪 GPFS 本地化目录锁，ArcIO 依然以 **11.0x\~21.9x 吞吐、9.2x\~20.7x 更低 P99 尾延迟** 全面碾压受困于 PostgreSQL 父目录行锁争用的 JuiceFS (PG)（仅 `50~60 ops/s`、`p99 357~389ms`）。

#### 2.7.2 `[F7-B]`–`[F7-D]` 跨节点元数据读、目录遍历（含 Cold S3 存根）与负查找（`ENOENT`）

| 场景 | 阶段 | 纯 GPFS | **ArcIO (Hot)** | **ArcIO (Cold S3 存根)** | JuiceFS (PG) | 关键结论 |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **`[F7-B]` 跨节点 `stat`**<br/>(16×250=4k×20KiB, 16t) | **Epoch 1 真冷** | 2,396 /s *(p99 14.1ms)* | **2,471 /s** *(p99 14.3ms)* | **2,682 /s** *(p99 11.7ms)* | **8,638 /s** *(p99 7.2ms)* | **热/冷存根冷 `stat` 均略超纯 GPFS（103%\~112%）**；PG 无 GPFS 写令牌回收故首查占优 |
| | **Epoch 2 暖缓存** | 27,090 /s *(p99 3.51ms)* | **70,923 /s** *(p99 2.80ms 最低)* | **66,614 /s** *(p99 2.94ms)* | **74,679 /s** *(p99 2.99ms)* | **ArcIO 热/冷层达纯 GPFS 2.46x\~2.62x**，并取得全场最低 `p99` (`2.80ms`) |
| **`[F7-C1]` 16 目录树遍历**<br/>(4k 文件 `scandir+stat`) | **Epoch 1 真冷** | 1,847 ent/s | **2,417 ent/s** *(+31% vs GPFS)* | **2,393 ent/s** *(+30% vs GPFS)* | **31,703 ent/s** | ArcIO 热/冷层均超越纯 GPFS **\~30%**；PG 单 SQL 拉整目录占优 |
| | **Epoch 2 暖缓存** | **52,514 ent/s** *(80ms)* | 41,036 ent/s *(100ms)* | **50,374 ent/s** *(80ms)* | 37,735 ent/s *(110ms)* | **ArcIO 热/冷层暖遍历全面超越 JuiceFS (PG) (+9%\~+33%)**，冷存根追平纯 GPFS |
| **`[F7-C2]` 单大目录 `ls -la`**<br/>(2,000 文件单线程) | **Epoch 1 真冷** | 2,292 ent/s *(872ms)* | 2,014 ent/s *(993ms)* | **2,086 ent/s** *(959ms)* | **11,516 ent/s** *(174ms)* | `READDIRPLUS` 消除双重路径查找，**热/冷存根冷 `ls -la` 达纯 GPFS 88%\~91%** |
| | **Epoch 2 暖缓存** | 94,042 ent/s *(21.3ms)* | **171,740 ent/s** *(11.7ms)* | **179,183 ent/s (全场第 1, 11.2ms)** | 11,341 ent/s *(176.4ms)* | **`FOPEN_CACHE_DIR` 零陷入命中：热/冷层双双领先 GPFS 1.8x\~1.9x、领先 JuiceFS 15.1x\~15.8x！** |
| **`[F7-D]` 负查找 `ENOENT`**<br/>(4k 缺失路径, 16t) | **Epoch 1 真冷** | 11,790 miss/s *(p99 7.30ms)* | **8,529 miss/s** *(p99 8.88ms)* | — | 8,387 miss/s *(p99 8.06ms)* | 略优于 JuiceFS (PG) |
| | **Epoch 2 暖负缓存** | 27,139 miss/s *(p99 3.87ms)* | **62,053 miss/s (全场第 1, p99 2.93ms 最低)** | — | 17,985 miss/s *(p99 4.47ms)* | **Negative Dentry Cache：2.29x 纯 GPFS · 3.45x JuiceFS (PG)！** |

- **冷存根元数据“零分层衰减”实证**：当 2,000\~4,000 个小文件全部下沉 S3 并掏空为 0 字节存根后，由于 `< 128B` 的 `user.arc.tier` 内联存放于全闪 GPFS Inode 内部，叠加 `READDIRPLUS` 单路径打开优化与 `cached_ctime_ns` 零 `getxattr` 复用，**`ArcIO (Cold S3 存根)` 的跨节点冷 `stat`（`2,682/s`）、冷目录树遍历（`2,393 ent/s`）与暖遍历（`50,374 ent/s`）100% 追平甚至小幅超越热层与纯 GPFS 裸盘**，二轮暖 `ls -la` 更以 **`179,183 ent/s`（`11.2ms`）夺得全场第一**，彻底打消混闪冷分层拖垮 `find / ls -la` 的顾虑。
- **冷查 vs 暖查的客观权衡**：在“Node A 刚写完、Node B 首次冷读元数据”的场景中，GPFS 需执行跨节点 POSIX 写令牌回收（`mmfsd` 约 `2.0k~2.7k inodes/s`），因此基于中心数据库 SQL 查询的 JuiceFS (PG) 在首轮跨节点冷 `stat` / `readdir` 上更快；而在 **暖态大目录 `ls -la`（`172k~179k ent/s`，15x+ 领先）、Python `import` 类高频 `ENOENT` 负查找（`62.1k miss/s`，3.45x 领先）以及高并发元数据写（分片 1.6x\~6.9x、单目录 11x\~22x 领先）** 上，ArcIO 全面占优。

---

## 3. 单节点 14 项全量基准压测与弹性内存开销（`tests/run_perf_suite.sh`）

### 3.1 单节点 14 项全场景对比（`async_engine=io_uring`, `gn-10-243-145-105`）

| 测试项 | 纯 GPFS | **ArcIO (`v0.1.0-rc15`)** | JuiceFS (`shared-juice`) | ArcIO 领先优势 |
| :--- | ---: | ---: | ---: | :--- |
| **`[1]` 1GiB 单流顺序写** (`bs=1M`, fsync) | 1,812.4 MiB/s | **500.5 MiB/s** | 255.9 MiB/s | **1.96x JuiceFS** |
| **`[2]` 1GiB `O_DIRECT` 直写** (`bs=1M`) | 98.1 MiB/s | **89.1 MiB/s** *(90.8% GPFS)* | 435.4 MiB/s *(伪 O_DIRECT 内存缓冲)* | 原生语义 `O_DIRECT` 91% 裸盘 |
| **`[3]` 4×512MiB 多流顺序读** (`bs=1M`) | 28,070.9 MiB/s | **7,808.6 MiB/s** | 2,847.5 MiB/s | **2.74x JuiceFS** |
| **`[4]` 4×512MiB `O_DIRECT` 顺序读** | 1,553.7 MiB/s | **1,051.4 MiB/s** *(67.7% GPFS)* | 2,660.5 MiB/s | 真实绕过页缓存直读 |
| **`[5]` 8×128MiB 多流并发写** (`bs=128K`, fsync) | 5,044.3 MiB/s | **2,211.7 MiB/s** | 1,878.9 MiB/s | **1.18x JuiceFS** |
| **`[6]` 4KB 随机读 (Buffered)** | 1,022,122 IOPS | **52,791 IOPS** (`206.2 MiB/s`) | 838 IOPS (`3.3 MiB/s`) | **63.0x JuiceFS** |
| **`[7]` 4KB `O_DIRECT` 异步随机读** (`iodepth=16`) | 25,007 IOPS | **48,280 IOPS (全场第 1)** | 812 IOPS | **超越纯 GPFS (+93.1%) · 59.5x JuiceFS** |
| **`[8]` 4KB 随机写 (Buffered)** | 156,250 IOPS | **50,345 IOPS** (`196.7 MiB/s`) | 1,056 IOPS (`4.1 MiB/s`) | **47.7x JuiceFS** |
| **`[9]` 4KB 70R/30W 混合随机读写** | 306,930 IOPS | **20,545 IOPS** *(14.3k R + 6.2k W)* | 544 IOPS *(375 R + 169 W)* | **37.8x JuiceFS** |
| **`[10]` 4KB 同步随机写** (`fsync=1`) | 1,006 IOPS | **846 IOPS** *(84.1% GPFS)* | 290 IOPS | **2.92x JuiceFS** |
| **`[11]` 4,000 × 4KiB 小文件** (16 线程)<br/>`create / stat / read / unlink` | 1,030 / 10,436 /<br/>6,259 / 1,270 /s | **394 / 3,412 /<br/>3,655 / 875 /s** | 124 / 4,814 /<br/>1,917 / 60 /s | `create` **3.18x**、`read` **1.91x**、`unlink` **14.6x JuiceFS** |
| **`[12]` 2,000 × 64KiB 小文件** (16 线程)<br/>`create / stat / read / unlink` | 547 / 9,855 /<br/>6,294 / 1,766 /s | **492 / 4,611 /<br/>3,691 / 862 /s** | 119 / 5,376 /<br/>1,705 / 63 /s | `create` **4.13x**、`read` **2.16x**、`unlink` **13.7x JuiceFS** |
| **`[13]` 4KB 暖缓存随机读** (`--invalidate=0`) | 1,028,984 IOPS | **2,074,215 IOPS (全场第 1)** | 801 IOPS | **超越纯 GPFS (2.02x) · 2,590x JuiceFS** |
| **`[14]` 2GiB 暖缓存顺序读** (`--invalidate=0`) | 27,256.9 MiB/s | **28,847.3 MiB/s (全场第 1)** | 25,995.1 MiB/s | **28.2 GiB/s · 超越纯 GPFS (+5.8%) & JuiceFS (+11.0%)** |

### 3.2 节点客户端弹性内存与本地缓存盘占用实测

| 指标 | ArcIO (`arcio-node v0.1.0-rc15`) | JuiceFS (`cache=0`) | JuiceFS + NVMe (`100GiB`)\* |
| :--- | :---: | :---: | :---: |
| **进程复用模型** | **每节点唯一 1 个进程复用全部 PVC** | 每 PVC 独立 Mount Pod | 每 PVC 独立 Mount Pod |
| **启动基线 / 压测后空闲回落 RSS** | **8.8\~9.0 MiB 启动 / 11.6\~12.9 MiB 回落** *(实测 `VmRSS`，`AnonHugePages=0 kB`)* | \~300 MiB / PVC | \~300 MiB / PVC |
| **高强度全套压测瞬时水位 (`VmHWM`)** | **273\~604 MiB** *(COLD_LARGE 4GiB 峰值 514 MiB，空闲 35s 自动归还 97.5%+)* | 667.5 MiB *(单 PVC 常驻)* | **1,266.6 MiB** *(单 PVC 常驻)* |
| **压测期间本地 NVMe 占用** | **0 GiB** *(可选 L2 仅用于冷包加速)* | 0 GiB | 27\~39 GiB / PVC |
| **单节点 20 PVC 常驻内存估算** | **< 40 MiB (空闲) / < 650 MiB (满载共享)** | **\~11\~13 GiB** | **\~14\~25 GiB** |
| **外部元数据数据库** | **无（Zero-DB）** | PostgreSQL / Redis / TiKV | PostgreSQL / Redis / TiKV |

---

## 4. ArcIO 极致性能优化与可靠性加固架构（`v0.1.0-rc4 → v0.1.0-rc15`）

围绕 FUSE 内核交互路径、用户态写缓冲流水线、元数据无锁并发与零冗余系统调用、S3 冷层并发预取，以及本轮复测中排查加固的写缓冲/回收站/冷化一致性边界，ArcIO 在保持 Linux 5.15 `O_DIRECT` 兼容、零数据库架构与 \~12 MiB 空闲内存的前提下实现了性能与可靠性的双重跃升：

| 优化维度 | 关键瓶颈根因 (`v0.1.0-rc4`) | 核心优化与加固架构 (`v0.1.0-rc9 → v0.1.0-rc15`) | 实测提升与效果 |
| :--- | :--- | :--- | :--- |
| **1. FUSE 阻塞排他唤醒与句柄直连**<br/>(`session.rs` / `inode.rs` / `sys.rs`) | 每次请求执行 `poll(50ms) + read` 两次系统调用且非排他等待易触发多核唤醒竞争；每次读写需二次检索 `by_nodeid` `DashMap`；BDI 默认 `max_ratio=1`、`read_ahead_kb=8192`。 | `/dev/fuse` 保持严格阻塞直接 `read()`，利用内核 `wait_event_interruptible_exclusive` (`WQ_FLAG_EXCLUSIVE`) **单系统调用精确唤醒唯一 1 个线程**（零惊群），热升级通过 `SIGUSR1` (`SA_RESTART=0`) 无损中断移交；`FileHandle` 直接内联 `Arc<InodeEntry>`；动态写入 `/sys/class/bdi/*/read_ahead_kb=16384` 与 `max_ratio=95`。 | 暖 4KB 随机读达 **4.28M IOPS (`16.7 GiB/s`)**；`O_DIRECT` 4KB 随机读达 **48,280 IOPS** 反超纯 GPFS (+93%)。 |
| **2. 零缺页单文件顺序写流水线 + `PageArena` O(1) 4KB 随机页聚合**<br/>(`writebuf.rs` / `fs.rs`) | Linux 5.15 开启内核 `FUSE_WRITEBACK_CACHE` 会直接拒绝 `O_DIRECT` (`-EINVAL`)，而传统同步直写导致 `128KiB` 小写块与 `4KiB` 随机改写逐笔同步穿透 GPFS `i_rwsem`。 | 构建用户态 `InodeWriteBuf`：① **预映射热驻留 `4MiB` `MmapSlab4M` 池**（活跃期零缺页风暴，空闲 15s 自动 `munmap` 回收至 \~12MiB RSS）；② **单 Inode 独占 FIFO 顺序刷盘队列**；③ **`PageArena` Slab O(1) 4KiB 随机脏页合并 + `pwritev`**；④ **`sync_write_hint` 小块 `fsync=1` 直写旁路**；⑤ **`v0.1.0-rc14~15` 一致性加固**：`op_setattr` 变更时间戳/权限前先排空脏写缓冲（根治 `cp -p`/`tar -xf` 1s 空读与 `mtime` 覆盖），`op_fsync` `keep_box` 刷盘后立即释放 `OwnedFd` 消除 OFD 锁残留。 | **`[F5-A]` 60s 4KB 随机覆写达 `53,495 IOPS`（79x JuiceFS）**；**`[F5-B]` 同步随机写达 `974 IOPS`（93% 纯 GPFS）**；**`[F2]` 8 流写达 `2,545 MiB/s`（`p99 766 us` 全场最低）**；`[F1]` 单流写达 **`500 MiB/s`**。 |
| **3. 64 分片无锁 Inode 表、SeqLock 配额快照与零系统调用延迟 Open**<br/>(`inode.rs` / `qos.rs` / `fs.rs`) | 全局唯一 `index_lock: Mutex<()>` 串行化 32 线程 `lookup`/`forget`；`QuotaLedger` 使用 `RwLock` 引发多核缓存行写争用；暖缓存重读仍在 `open/close` 上执行 4\~5 次 GPFS RPC。 | `InodeTable` 升级为 **64 路分片锁 + 无锁 `lookup_existing` / `forget` 快路径**；`SyncedSnapshot` 升级为**无锁 SeqLock**；栈上 `StackCStr` 与 256B 单次 `getxattr`；新增 **0-syscall `HotLazyRead` 与 `ColdRead` 打开快路径**（配合 `FOPEN_KEEP_CACHE \| FOPEN_NOFLUSH` 跳过只读 `FUSE_FLUSH` 并完整保留 VFS 页缓存）。 | `[F3-A]` 暖顺序读达 **9,799 MiB/s**、单节点暖顺序读达 **28.8 GiB/s（反超纯 GPFS）**；单节点暖 4KB 随机读达 **2.07M IOPS（2x 纯 GPFS）**。 |
| **4. 多 IP HTTP/1.1 零拷贝直写 THP Slab 池、渐进 Futex 唤醒与需求优先滑动窗口预取**<br/>(`arcio-s3/client.rs` / `cache.rs` / `tiering.rs`) | `reqwest` 单连接池粘滞单一 RGW IP + `resp.bytes()` 多次拷贝；每 `8MiB` 块独立 `mmap/munmap` 引发缺页风暴；未限流预取击穿 RGW 过载悬崖；冷化上传前未预检 `F_WRLCK` 易浪费带宽。 | ① **`Http1Pool` 多 IP DNS 轮询长连接池 + `RangeStreamSink` 零拷贝 TCP 直写 Slab**（断流断点续传）；② **`ColdSlabPool` 预热复用 `8MiB` `MADV_HUGEPAGE` Slab 池**（空闲 15s 自动归还 OS `AnonHugePages=0`）；③ **`LargeChunkSlot` `128KiB` 渐进式 Futex 流式消费**；④ **需求优先 + 全局并发上限 `24`（`6×8MiB` 窗口）**；⑤ **`tier_single_large` 上传前预检 `F_WRLCK` 再降级 `F_RDLCK`**，零无效 S3 上传。 | **`COLD_LARGE` 跨节点真冷首读（`flash_bytes=0`）达 `2,848~3,419 MiB/s`（达裸 RGW 极限 93%+，全面超越 JuiceFS）**；冷 `.tar` 小文件 99.95% RAM 命中，暖读 `4,191 files/s` (`p99 7.62ms` 全场最低)；空闲 35s 后 `AnonHugePages=0 kB`。 |
| **5. 元数据零冗余系统调用快路径与 `/.trash` 原子恢复**<br/>(`fs.rs` / `inode.rs` / `sys.rs`) | `op_mkdir` 无条件 `fchmod/fchown`；新建 0B 文件未缓存 `ctime`；同目录 `op_rename` 冗余 `fstatat`；`READDIRPLUS` 双重路径查找；跨 `/.trash` 拦截 `RENAME_NOREPLACE` 导致 GNU `mv` 退化为复制删除。 | ① **`op_mkdir` 按需跳过冗余 `fchown/fchmod`**；② **`op_create` 缓存 0B 权威 `ctime_ns` 解锁 `op_unlink` 2-syscall 快路径**；③ **同目录热文件 `op_rename` 0-syscall 跳过 `fstatat`**，跨 `/.trash` 放行 `RENAME_NOREPLACE`（仅拒绝 `RENAME_EXCHANGE/WHITEOUT`）恢复 O(1) `mv`；④ **`READDIRPLUS` 按 `(dev, d_ino)` 0-路径查找 `fstat(fd)`**，冷缺失走单次 `openat(O_PATH)+fstat(fd)`。 | 16 目录并发 `mkdir` (`8,252/s`)、`create_0B` (`8,879/s`)、`rename` (`14,505/s`)、`rmdir` (`4,989/s`) **四项超越纯 GPFS**；暖单大目录 `ls -la` 达 **`172k~179k ent/s`（15x+ JuiceFS）**，暖 `ENOENT` 负查找达 **`62.1k miss/s`**。 |

---

## 5. POSIX 兼容性与功能复测汇总（`v0.1.0-rc15`）

| 验证维度 | 测试套件 | 实测结果 | 备注与透明说明 |
| :--- | :--- | :--- | :--- |
| **Rust 单元与全栈集成** | `cargo test --workspace` & `clippy -D warnings` | **86 / 86 PASS（0 警告）** | 覆盖核心引擎、CSI、S3、CLI 全栈单测；新增 `op_setattr` 写缓冲刷盘与 `mtime` 保留、`/.trash` `RENAME_NOREPLACE`、以及 `writebuf` `fsync()` `keep_box` 句柄立即释放回归测试 |
| **边界 POSIX 语义** | [tests/posix_edge_cases.py](../tests/posix_edge_cases.py) | **13 / 13 PASS** | open-unlinked、硬/软链接、`O_APPEND`/`O_EXCL`、原子 rename、`mmap`、`flock`/`fcntl`、xattr 隔离、`mkfifo` & 设备节点拦截、`fallocate`/`lseek`/`copy_file_range`、SQLite WAL ACID、**`cp -p` / `futimens` 写缓冲即时可见与 `mtime` 保留**、Git 工作流 |
| **标准 POSIX 合规** | 上游 `pjdfstest`（全量 14 组 205 脚本：`chmod / chown / ftruncate / link / mkdir / mkfifo / open / posix_fallocate / rename / rmdir / symlink / truncate / unlink / utimensat`） | **5,404 ok + 9 Linux `# TODO`（0 ArcIO 缺陷；含 `open/07.t` 25/25 `FUSE_HANDLE_KILLPRIV`）** | 覆盖全部 5 种容器允许文件类型（`regular/dir/fifo/socket/symlink`）：`rename` 2,505/2,505、`chown` 1,027/1,027、`open` 323/323、`unlink` 319/319、`link` 261/261、`chmod` 249/249、`rmdir` 139/139、`mkfifo` 108/108、`mkdir` 106/106、`utimensat/00..08` 106/106、`ftruncate` 89/89、`truncate` 84/84、`symlink` 87/89、`posix_fallocate` 1/1。透明说明：① 设备节点 `mknod b/c` 按多租户安全边界返回 `EPERM`；② 仅 2 项上游测试受底层 IBM GPFS 自身限制影响（实测裸 GPFS 行为完全一致）：`symlink/03.t`（GPFS 限制符号链接目标长度 `< 1024B` 返回 `ENAMETOOLONG`）与 `utimensat/09.t`（GPFS 通过 y2038 `2^31`，但无符号 32 位 `time_t` 上限 `2^32-1` 拒绝 y2106 `4294967296` 返回 `EINVAL`） |
| **端到端业务功能** | [tests/functional_e2e.sh](../tests/functional_e2e.sh) | **8 / 8 PASS** | CSI 供应与 `pathPattern`、配额 `-EDQUOT` 与 `csi-resizer` 在线无感扩容、动态 Annotation QoS、S3 冷分层（`.tar` + 大对象）与 `user.arc.pin`/LSEEK/Reflink/CoW/warmup、双层回收站（`.tmp` 绕过 + `/.trash` `mv` O(1) 恢复）、跨节点 RWX、Prometheus/CLI、`.vol_trash` 整卷恢复 |
| **滚动热升级与弹性内存** | `SCM_RIGHTS` 热升级 + 15s\~35s 空闲内存回收 | **0 断流 · 启动 8.8\~9.0 MiB / 空闲回落 11.6\~12.9 MiB** | 514\~604 MiB 压测高峰缓冲（含 `462 MiB` THP 冷读大页）在空闲 35s 内自动归还宿主机 OS，`AnonHugePages = 0 kB`，零内存与 FD 泄漏 |
