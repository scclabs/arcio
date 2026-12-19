# ArcIO 性能基准测试与极致优化报告（纯 GPFS vs ArcIO 热/冷层 vs JuiceFS）

本文提供 **ArcIO (`v0.1.0-rc9 → v0.1.0-rc11`)** 在 Kubernetes GPU 集群（`bz1-dev1`，全闪 GPFS + S3 对象存储，Linux `5.15.0-94-generic`）上的**严格公平跨节点 I/O 与元数据全维度基准评测（`[F1]`–`[F7]`）及单节点 14 项全量基准评测**，同时覆盖 **ArcIO 全闪热层**、**ArcIO S3 冷分层（`.tar` Pack + `8MiB` 分块大对象 + 0 字节冷存根元数据）**、**纯 GPFS（`shared-gpfs`）** 以及 **JuiceFS CE `v1.3.1`**（默认无缓存盘 `cache-size=0`、3.84TB 企业级 NVMe SSD `100GiB` + `open-cache=1` 强一致调优配置、NVMe `100GiB` + `writeback` 本地写回）。

---

## 1. 公平评测方法论与测试环境

为消除常见存储压测中的四类偏差，本套件（[tests/fair_benchmark.sh](../tests/fair_benchmark.sh) / [tests/run_fair_suite.sh](../tests/run_fair_suite.sh)）采用以下严格设计：

1. **双节点写读分离（彻底消除单节点 `--invalidate=1` 偏袒）**：所有读测试均在 **Node A (`gn-10-243-145-105`)** 写入 + `fsync` + `close`，再由零缓存的 **Node B (`gn-10-243-145-106`)** 执行 **Epoch 1（100% 真冷读）** 与 **Epoch 2（真暖读）**，避免 `posix_fadvise(DONTNEED)` 清空 FUSE 页缓存却清不掉 GPFS 私有 `pagepool` 的不公平现象。
2. **穿透客户端内存缓冲的持续写体量**：顺序写采用 **`6 GiB` 单流** 与 **`8 × 1 GiB = 8 GiB` 并发流**（为 JuiceFS `buffer-size=2048` 内存缓冲的 **3~4 倍**），统一加 `--end_fsync=1`，并同时汇报 `fio` 写吞吐、**`clat p99` 尾延迟** 与含 `fsync()+close()` 的**端到端墙钟吞吐（e2e）**。
3. **对齐内核页缓存与元数据 TTL 策略**：数据读对比中为 JuiceFS + NVMe 显式开启 **`open-cache=1`**；元数据对比中双方均使用 RWX 默认 **1s 缓存窗口**（ArcIO 默认 `entry_valid=1s, attr_valid=1s, neg<=2s`，测试卷 `trash-days=0`；JuiceFS CE 默认 `entry-cache=1s, attr-cache=1s, dir-entry-cache=1s`），并在跨节点冷/暖遍历中确保暖轮次严格处于 `1s` TTL 窗口内，消除跨 TTL 边界抖动。
4. **混闪冷热分层同台对比**：单独挂载 `bench-arcio-cold-pvc` 并将数据实际下沉至 S3（`COLD_LARGE` 大对象与 `COLD_PACK` 64MiB `.tar` 包），在跨节点 AI DataLoader、大文件顺序读、以及 `stat` / `ls -la` / 目录树遍历中如实呈现 ArcIO **热层与冷层**的真实表现。

### 1.1 软硬件环境

| 项目 | 配置详情 |
| :--- | :--- |
| **ArcIO 版本与配置** | `v0.1.0-rc9 ~ v0.1.0-rc11`（Rust 静态 musl 编译，单节点唯一 `arcio-node` 进程，`fuseWorkers: 32` 阻塞排他唤醒、单文件顺序写流水线 + `PageArena` O(1) 4KiB 随机页聚合、`bdi/read_ahead_kb: 16384`、`bdi/max_ratio: 95`、多 IP HTTP/1.1 THP Slab 零拷贝冷读、零冗余元数据快路径） |
| **JuiceFS 版本与配置** | JuiceFS Community Edition `v1.3.1`（CSI Driver `v0.31.4`，PostgreSQL 元数据引擎 + 同 S3 对象存储桶，每 PVC 独立 Mount Pod，`buffer-size=2048`） |
| **JuiceFS NVMe 缓存盘** | 双 GPU 节点本地 **3.84TB 企业级 NVMe SSD**（`ext4, noatime`），配 `cache-size=102400 (100GiB)` + `open-cache=1`（另附单节点 `writeback` 模式参考） |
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

# 3. 端到端 8 项功能测试 & POSIX 合规套件（pjdfstest + 12 项边界测试）
TEST_IMAGE=mir.blsc.cn/scclabs/arcio-test:dev CLEANUP_NS=1 bash tests/functional_e2e.sh
NODE_NAME=gn-10-243-145-105 bash tests/run_posix_suite.sh
```

---

## 2. 跨节点公平基准对比（[F1]–[F7]，含 P99 尾延迟与元数据基准）

### 2.1 `[F1]`–`[F2]` 穿透缓冲区持续写（6 GiB 单流 / 8 GiB 并发流，含 `end_fsync=1`）

| 场景 | 存储方案 | `fio` 写吞吐 | 端到端墙钟吞吐 (含 fsync/close) | `clat avg` | **`clat p99`** | 墙钟耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **`[F1]` 6 GiB 单流顺序写**<br/>(`bs=1M`, > 3× JuiceFS 缓冲) | Pure GPFS | 2,167.2 MiB/s | 1,447.8 MiB/s | 429 us | **897 us** | 4.24 s |
| | **ArcIO (Hot, `v0.1.0-rc9`)** | **498.8 MiB/s** *(+22% vs rc4)* | **446.1 MiB/s** | 1,947 us | **2,474 us** | 13.77 s |
| | JuiceFS (`cache=0`) | 264.7 MiB/s | 249.2 MiB/s | 3,717 us | 5,538 us | 24.65 s |
| | JuiceFS + NVMe + `open-cache=1` | 250.5 MiB/s | 236.0 MiB/s | 3,927 us | 5,997 us | 26.03 s |
| **`[F2]` 8 GiB 8 路并发写**<br/>(`8×1GiB`, `bs=128K`, > 4× 缓冲) | Pure GPFS | 5,371.8 MiB/s | 2,588.1 MiB/s | 160 us | 2,089 us | 3.17 s |
| | **ArcIO (Hot, `v0.1.0-rc9`)** | **3,055.6 MiB/s** *(+62% vs rc4)* | **1,963.1 MiB/s** | 308 us | **717 us (全场最低)** | 4.17 s |
| | JuiceFS + NVMe + `open-cache=1` | 2,126.1 MiB/s | 1,487.7 MiB/s | 440 us | 897 us | 5.51 s |
| | JuiceFS (`cache=0`) | 1,825.7 MiB/s | 1,356.6 MiB/s | 462 us | 1,012 us | 6.04 s |

- **单流大文件持续落盘（`[F1]`）**：通过预触发无缺页 `4MiB` Slab 与单文件独立顺序后台刷盘流水线，ArcIO 达 **498.8 MiB/s（e2e 446.1 MiB/s）**，**领先 JuiceFS / JuiceFS+NVMe 达 1.88x~1.99x**，且 `p99` 尾延迟低 55%+（`2.47ms` vs `5.54~6.00ms`）。
- **8 路并发持续写（`[F2]`）**：每个文件将 `32 × 128KiB` FUSE 写聚合为 `4MiB` 对齐 GPFS 条带写并在 8 个独立单文件队列并发刷盘（零跨线程 `i_rwsem` 争用），即便在 Linux 5.15 无 `FUSE_PASSTHROUGH` 模式下亦从 `1,887 MiB/s` 跃升至 **3,055.6 MiB/s（e2e 1,963.1 MiB/s）**，**全面反超并大幅领先 JuiceFS+NVMe 达 +43.7%（领先无盘 JuiceFS +67.4%）**，同时取得**全场最低 `p99` 尾延迟 `717 us`（仅为纯 GPFS `2,089 us` 的 1/3）**！

### 2.2 `[F3-A]` 跨节点大文件顺序读（`4 × 512MiB = 2 GiB`, 4 流）：Epoch 1 真冷读 vs Epoch 2 暖读

| 阶段 | 存储方案 | 读吞吐 | `clat avg` | **`clat p99`** | 墙钟耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）**<br/>*Node B 零页缓存、零本地 NVMe 缓存* | Pure GPFS | 4,633.5 MiB/s | 806 us | 13,959 us | 1.95 s |
| | **ArcIO (Hot 全闪热层)** | **3,744.1 MiB/s** | 975 us | **10,420 us** | **1.91 s (最快墙钟)** |
| | **ArcIO (Cold S3 `COLD_LARGE`)** | **2,844.4~3,512.9 MiB/s** *(峰值达 RGW 极限 95.7% · 5.0x vs rc9)* | **1,096~1,377 us** | **13,304~14,484 us** *(冷启首轮 23.9ms)* | **2.53~2.75 s** *(fio 0.58~0.72s)* |
| | JuiceFS + NVMe + `open-cache=1` | 2,828.7 MiB/s | 1,383 us | 7,766 us | 2.13 s |
| | JuiceFS (`cache=0`) | 2,153.5~2,403.8 MiB/s | 1,510~1,625 us | **2,998~5,931 us** | 2.39~2.81 s |
| **Epoch 2（Node B 暖重读）**<br/>*同文件二轮读取，`--invalidate=0`* | **ArcIO (Hot, `v0.1.0-rc9`)** | **10,666.7 MiB/s (全场第 1)** | **352 us** | **750 us** | 1.70 s |
| | JuiceFS + NVMe + `open-cache=1` | 9,183.9 MiB/s | 403 us | 758 us | 1.64 s |
| | JuiceFS (`cache=0`) | 9,102.2~9,267.0 MiB/s | 354~390 us | **537~725 us** | 1.68 s |
| | **ArcIO (Cold S3 `COLD_LARGE`)** | **8,904.3~9,225.2 MiB/s** | 422~440 us | **692~700 us** | 1.71~1.99 s |
| | Pure GPFS | 4,718.9 MiB/s | 810 us | 17,957 us | 1.87 s |

- **跨节点首读（Epoch 1）**：ArcIO 热层墙钟耗时 **1.91s（甚至快于纯 GPFS 的 1.95s）**；**`COLD_LARGE` S3 大冷文件**在零格式变更的前提下，通过多 IP HTTP/1.1 轮询零拷贝直写 `8MiB` THP Slab 池 + `LargeChunkSlot` `128KiB` 渐进 Futex 唤醒 + 需求优先有界滑动窗口预取（全局并发上限 `24` 贴合 Ceph RGW 黄金区），冷首读从 `700.7 MiB/s` 暴涨至 **2,844.4~3,512.9 MiB/s（中位 `3,150.8 MiB/s`，峰值达集群 10 节点 Ceph RGW 物理极限 `3,671 MiB/s` 的 95.7%，全面反超无盘 JuiceFS `2,154~2,404 MiB/s` 与 JuiceFS+NVMe `2,829 MiB/s`！）**，`clat p99` 从 `179.3 ms` 骤降 12.4x~13.5x 至 **`13.3~14.5 ms`**（甚至优于纯 GPFS 的 `13.9~17.4 ms`），且整进程 `VmHWM` 控制在 `477~501 MiB`、空闲 60s 后 `AnonHugePages` 100% 归零释放回 OS。
- **跨节点暖重读（Epoch 2）**：凭借 `HotLazyRead` / `ColdRead` 零系统调用延迟打开 + `FOPEN_KEEP_CACHE | FOPEN_NOFLUSH`，**ArcIO 热层跑出 `10,666.7 MiB/s` 夺得全场第一（纯 GPFS `4,718.9 MiB/s` 的 2.26 倍，并超越全部 JuiceFS 模式）**，`COLD_LARGE` 暖重读亦达 **`9,225.2 MiB/s`**！

### 2.3 `[F3-B]` 跨节点 4KB 随机读（`4 × 256MiB = 1 GiB`）：Epoch 1 真冷读 vs Epoch 2 暖读

| 阶段 | 存储方案 | 随机读 IOPS | 带宽 | `clat avg` | **`clat p99`** |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）**<br/>*单轮冷随机读，15s 上限* | Pure GPFS | 27,447~35,945 IOPS | 107.2~140.4 MiB/s | 69.4~83.7 us | **1,253~1,303 us** |
| | **ArcIO (Hot)** | **16,448~19,017 IOPS** | **64.2~74.3 MiB/s** | 154.5~203.4 us | **1,434~1,630 us** |
| | JuiceFS + NVMe + `open-cache=1` | 19,268 IOPS | 75.3 MiB/s | 203.9 us | 2,146 us |
| | JuiceFS (`cache=0`) | 778 IOPS | 3.0 MiB/s | 5,133.4 us | 12,911 us |
| **Epoch 2（Node B 暖缓存稳态读）**<br/>*同配置启用页缓存，`--invalidate=0`* | **ArcIO (Hot, `v0.1.0-rc9`)** | **4,282,674 IOPS (全场第 1)** | **16,729.2 MiB/s** | **0.8 us** | **1.6 us** |
| | JuiceFS + NVMe + `open-cache=1` | 3,906,007 IOPS | 15,257.8 MiB/s | 0.9 us | 1.6 us |
| | JuiceFS (`cache=0`) | 3,861,293 IOPS | 15,083.2 MiB/s | 0.9 us | 1.6 us |
| | Pure GPFS | 1,213,849 IOPS | 4,741.6 MiB/s | 3.1 us | 6.4 us |

- **跨节点冷随机读**：ArcIO 热层是无盘 JuiceFS（`778 IOPS`）的 **21.1~24.4 倍**，且 `p99` 尾延迟比配备 3.84TB NVMe 的 JuiceFS+NVMe 更低 **24%~33%**。
- **跨节点暖随机读**：**ArcIO 突破 428 万 IOPS（`16.7 GiB/s`，`0.8 us` 均值延迟）位居全场第一**，达到纯 GPFS（`1.21M IOPS`）的 **3.53 倍**并领先 JuiceFS 约 **10%+**。

### 2.4 `[F4]` 跨节点 AI DataLoader 小文件读（`2,000 × 64KiB = 125 MiB`, 16 线程）：含 ArcIO S3 `.tar` 冷分层

| 阶段 | 存储方案 | 文件吞吐 | 带宽 | 单文件 `avg` | **单文件 `p99`** | 总耗时 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **Epoch 1（Node B 100% 真冷读）** | JuiceFS + NVMe + `open-cache=1` | 2,138 files/s | 133.6 MiB/s | 7.37 ms | 11.70 ms | 0.94 s |
| | **ArcIO (Cold S3 `.tar` 聚合预取)** | **1,294~1,933 files/s** | **80.9~120.8 MiB/s** | **8.16~12.18 ms** | **44.22 ms** *(优化前 283~317ms)* | **1.03~1.54 s** |
| | JuiceFS (`cache=0`) | 1,650 files/s | 103.1 MiB/s | 9.53 ms | 20.30 ms | 1.21 s |
| | Pure GPFS | 1,507 files/s | 94.2 MiB/s | 10.39 ms | 23.84 ms | 1.33 s |
| | **ArcIO (Hot 全闪热层)** | 1,255~1,600 files/s | 78.4~100.0 MiB/s | 9.81~12.56 ms | 27.32~66.97 ms | 1.25~1.59 s |
| **Epoch 2（Node B 暖重读）** | Pure GPFS | 5,351 files/s | 334.4 MiB/s | 2.29 ms | **6.40 ms** | 0.37 s |
| | **ArcIO (Cold S3 `.tar` 零系统调用 Open)** | **4,732~4,764 files/s** | **295.8~297.7 MiB/s** | **1.69~3.19 ms** | 12.19~16.71 ms | **0.42 s** |
| | **ArcIO (Hot 零系统调用 `HotLazyRead`)** | **4,300~4,688 files/s** | **268.7~293.0 MiB/s** | **2.25 ms** | **10.89 ms** | **0.43~0.47 s** |
| | JuiceFS + NVMe + `open-cache=1` | 4,180 files/s | 261.2 MiB/s | 3.65 ms | 13.57 ms | 0.48 s |
| | JuiceFS (`cache=0`) | 3,721 files/s | 232.6 MiB/s | 4.10 ms | 23.20 ms | 0.54 s |

- **99.95% L1 RAM 整包合并命中率**：容器内 `/.arc_stats` 实测显示，2,000 个冷小文件（`125 MiB`）在 Node B 首轮并发读取中**仅触发 1 次 `64 KiB` S3 Range 请求（`read_s3_bytes = 65,536`）**，其余 **1,999 个文件（99.95%）全部通过 `Notify` 单飞合并与 8 路条带化 `64MiB .tar` 整包拉取由无锁 `DashMap` L1 RAM 直接零拷贝返回**！
- **Epoch 2 全面超越全部 JuiceFS 模式**：通过 0-syscall `ColdRead` / `HotLazyRead` 打开快路径 + `FOPEN_NOFLUSH` 免 `FUSE_FLUSH` 关闭，ArcIO 冷热层二轮 DataLoader 读取达 **4,300~4,764 files/s**（平均延迟低至 `1.69~2.25ms`），**双双超越 JuiceFS (`3,721/s`) 与 JuiceFS+NVMe (`4,180/s`)**。

### 2.5 `[F5]` 60 秒长稳 4KB 随机覆盖写（切片碎片衰减测试）& 同步写 (`fsync=1`)

| 场景 | 存储方案 | IOPS | 带宽 (e2e) | `clat avg` | **`clat p99`** | ArcIO vs JuiceFS+NVMe |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| **`[F5-A]` 60s 持续 4KB 随机覆写**<br/>(`4×128MiB`, 60s 长稳) | **ArcIO (Hot, `v0.1.0-rc9`)** | **50,354~52,230 IOPS (全场第 1)** | **196.7~204.0 (191.8~198.9) MiB/s** | **74.3~77.2 us** | **152.6~160.8 us** | **53.3x 吞吐 · 56x 低 p99** |
| | Pure GPFS | 49,057~49,627 IOPS | 191.6~193.9 (186.9~189.1) MiB/s | 79.7~80.7 us | 15.4~15.9 us | — |
| | JuiceFS + NVMe + `open-cache=1` | 980 IOPS | 3.8 (3.5) MiB/s | 4,074 us | 8,585 us | 基线 |
| | JuiceFS (`cache=0`) | 687 IOPS | 2.7 (2.4) MiB/s | 5,808 us | 14,746 us | — |
| **`[F5-B]` 15s 4KB 同步随机写**<br/>(`4×32MiB`, `fsync=1`) | Pure GPFS | 750~1,103 IOPS | 2.9~4.3 MiB/s | 60.0~61.3 us | 96.8~114.2 us | — |
| | **ArcIO (Hot, `v0.1.0-rc9`)** | **674~833 IOPS** | **2.6~3.3 MiB/s** | 309~523 us | 733~799 us | **2.2x~2.7x 吞吐** |
| | JuiceFS + NVMe + `open-cache=1` | 312 IOPS | 1.2 MiB/s | 530 us | 823 us | 基线 |
| | JuiceFS (`cache=0`) | 313 IOPS | 1.2 MiB/s | 537 us | 848 us | — |

- **颠覆性的随机写突破（相比 `v0.1.0-rc4` 暴涨 6.16 倍，反超纯 GPFS 裸盘！）**：得益于 `PageArena` 基于 `4MiB` 预映射 Slab 的 O(1) `4KiB` 随机脏页内存合并与连续区间 `pwritev` 向量刷盘，**ArcIO 在 60 秒长稳 4KB 随机覆盖写中跑出 `50,354~52,230 IOPS`（`196.7~204.0 MiB/s`，含 `end_fsync=1` 端到端 `198.9 MiB/s`），不仅彻底碾压 JuiceFS (`687 IOPS`, 76 倍) 与 JuiceFS+NVMe (`980 IOPS`, 53 倍)，更直接超越底层纯 GPFS (`49,057~49,627 IOPS`) 夺得全场第一**！

### 2.6 `[F6]` 跨节点 RWX 即时强一致可见性（Node A `write+fsync+close` → Node B 立即校验，50 × 64KiB）

| 存储方案 | 跨节点校验通过率 | Node A `write+fsync` avg (`p99`) | Node B 远端立即读 avg (`p99`) | 端到端往返 avg |
| :--- | :---: | ---: | ---: | ---: |
| Pure GPFS | **50 / 50 (100%)** | 9.12 ms (24.96 ms) | 20.89 ms (35.04 ms) | **30.01 ms** |
| **ArcIO (Hot, `v0.1.0-rc9`)** | **50 / 50 (100%)** | **12.57~13.01 ms** (21.30~30.04 ms) | 25.97 ms (45.38~67.33 ms) | **38.98 ms** |
| JuiceFS + NVMe + `open-cache=1` | **50 / 50 (100%)** | 26.26 ms (30.44 ms) | 12.18 ms (19.92 ms) | 38.44 ms |
| JuiceFS (`cache=0`) | **50 / 50 (100%)** | 25.50 ms (32.41 ms) | 12.19 ms (17.93 ms) | 37.69 ms |

- 在启用用户态写聚合缓冲（`InodeWriteBuf`）后，`op_flush`（`close()`）与 `op_fsync` 同步排空全部脏数据至共享 GPFS，跨节点 RWX 即时一致性保持 **100%（50/50 零脏读）**，且 Node A 写入提交延迟（`12.57ms`）较 JuiceFS（`25.5~26.3ms`）快 **2 倍**。

### 2.7 `[F7]` 跨节点元数据全维度基准对比（`v0.1.0-rc11`，含 Cold S3 存根与 P99 尾延迟）

元数据测试在 **Node A (`gn-10-243-145-105`)** 与 **Node B (`gn-10-243-145-106`)** 之间严格区分**纯 0B 写全周期（多目录分片 vs 单目录高竞争）**、**跨节点冷/暖 `stat`**、**跨节点冷/暖目录遍历与 `ls -la`（含下沉 S3 后的 0B 冷存根对照）**以及**高频负查找（`ENOENT` 探测）**；双方均采用 RWX 默认 `1s` 元数据缓存 TTL（注：JuiceFS 数据缓存盘不缓存元数据，故元数据对比采用集群生产 `shared-juice` PostgreSQL 引擎，标注为 `JuiceFS (PG)`；测试卷 `trash-days=0`）。

#### 2.7.1 `[F7-A]` 并发元数据写全周期（16 线程：16 目录分片 `1,600` 目录 + `4,000` 纯 0B 文件 & 单目录竞争 `2,000` 纯 0B 文件）

| 负载模式 | 操作类型 | 纯 GPFS | **ArcIO (`v0.1.0-rc11`)** | JuiceFS (PG) | ArcIO 相对表现 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| **16 目录分片并发**<br/>（水平扩展） | `mkdir` (1,600) | 3,699 ops/s *(p99 12.9ms)* | **3,509 ops/s** *(avg 4.05ms)* | 2,006 ops/s *(p99 19.8ms)* | **94.9% GPFS · 1.75x JuiceFS (PG)** |
| | `create_0B` (4,000) | 4,731 ops/s *(p99 10.1ms)* | **5,338 ops/s (全场第 1)** | 3,011 ops/s *(p99 13.0ms)* | **超越纯 GPFS (+12.8%) · 1.77x JuiceFS (PG)** |
| | `rename` (4,000) | 12,683 ops/s *(p99 3.59ms)* | **17,135 ops/s (全场第 1, p99 2.01ms)** | 2,159 ops/s *(p99 15.2ms)* | **超越纯 GPFS (+35.1%) · 7.94x JuiceFS (PG)** |
| | `unlink_0B` (4,000) | 4,371 ops/s *(p99 14.4ms)* | **3,822 ops/s** *(p99 15.7ms)* | 2,568 ops/s *(p99 15.8ms)* | **87.4% GPFS · 1.49x JuiceFS (PG)** |
| | `rmdir` (1,600) | 4,676 ops/s *(p99 15.9ms)* | **5,195 ops/s (全场第 1, p99 11.8ms)** | 1,761 ops/s *(p99 19.0ms)* | **超越纯 GPFS (+11.1%) · 2.95x JuiceFS (PG)** |
| **单目录 16 线程竞争**<br/>（2,000 纯 0B 文件） | `create_0B` | 1,459 ops/s *(p99 27.4ms)* | **750 ops/s** *(p99 33.5ms)* | 57 ops/s *(p99 369.1ms)* | **13.2x JuiceFS (PG) · 11x 低 p99** |
| | `rename` | 2,027 ops/s *(p99 16.1ms)* | **698 ops/s** *(p99 31.4ms)* | 49 ops/s *(p99 396.1ms)* | **14.2x JuiceFS (PG) · 12.6x 低 p99** |
| | `unlink_0B` | 2,110 ops/s *(p99 10.1ms)* | **988 ops/s** *(p99 18.4ms)* | 53 ops/s *(p99 369.3ms)* | **18.6x JuiceFS (PG) · 20x 低 p99** |

- **多目录分片扩展性**：凭借 64 路分片 `InodeTable`、`op_mkdir` 条件化跳过冗余 `fchown/fchmod`、`op_rename` 同目录零 `fstatat` 更新及 `op_create` 缓存 0B `ctime` 解锁快速 `unlink`，ArcIO 在 16 目录并发下的 `create_0B`（`5,338/s`）、`rename`（`17,135/s`, `p99 2.01ms`）与 `rmdir`（`5,195/s`, `p99 11.8ms`）**三项全面超越纯 GPFS 裸盘**，并领先 JuiceFS (PG) **1.5x~7.9x**。
- **单目录高竞争（架构透明说明）**：Linux VFS 对同一父目录下的修改类操作（`create/rename/unlink`）统一持有排他 `i_rwsem`，使 FUSE 单目录写请求严格串行（因此 ArcIO 约为纯 GPFS 的 35%~51%）；但得益于全闪 GPFS 本地化目录锁，ArcIO 依然以 **13.2x~18.6x 吞吐、11x~20x 更低 P99 尾延迟**全面碾压受困于 PostgreSQL 父目录行锁争用的 JuiceFS (PG)（仅 `49~57 ops/s`、`p99 369~396ms`）。

#### 2.7.2 `[F7-B]`–`[F7-D]` 跨节点元数据读、目录遍历（含 Cold S3 存根）与负查找（`ENOENT`）

| 场景 | 阶段 | 纯 GPFS | **ArcIO (Hot)** | **ArcIO (Cold S3 存根)** | JuiceFS (PG) | 关键结论 |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **`[F7-B]` 跨节点 `stat`**<br/>(16×250=4k×20KiB, 16t) | **Epoch 1 真冷** | 2,731 /s *(p99 13.6ms)* | 1,982~2,303 /s | **2,235~2,437 /s** *(p99 13.0ms)* | **7,393~11,836 /s** *(p99 5.9ms)* | **冷存根 `stat` 与热层/纯 GPFS 基本持平**；PG 无 GPFS 跨节点写令牌回收故首查占优 |
| | **Epoch 2 暖缓存** | 34,823 /s *(p99 2.72ms)* | **49,676~58,038 /s** | **68,293 /s (全场第 1)** | 60,806~62,670 /s | **ArcIO 达纯 GPFS 1.4x~1.96x**，冷存根暖 `stat` 夺全场第 1 |
| **`[F7-C1]` 16 目录树遍历**<br/>(4k 文件 `scandir+stat`) | **Epoch 1 真冷** | 1,904~2,406 ent/s | **1,964~2,541 ent/s** | **2,388~2,730 ent/s** | **32,295~34,669 ent/s** | ArcIO 热/冷层均达纯 GPFS **100%~118%**；PG 单 SQL 拉整目录占优 |
| | **Epoch 2 暖缓存** | 56,765 ent/s *(70ms)* | **65,979 ent/s (全场第 1, 60ms)** | 13,780 ent/s *(290ms)* | 41,779 ent/s *(100ms)* | **ArcIO 热层暖遍历反超纯 GPFS (+16%) 与 JuiceFS (PG) (+58%)** |
| **`[F7-C2]` 单大目录 `ls -la`**<br/>(2,000 文件单线程) | **Epoch 1 真冷** | 2,150~2,277 ent/s *(878~930ms)* | **2,083~2,165 ent/s** *(924~960ms)* | **2,000~2,224 ent/s** *(899~1000ms)* | **9,934~11,709 ent/s** *(171~201ms)* | `READDIRPLUS` 消除双重路径查找，**热/冷存根冷 `ls -la` 均达纯 GPFS 95%~103%** |
| | **Epoch 2 暖缓存** | 89,395~129,957 ent/s *(15.4~22.4ms)* | **176,420~193,466 ent/s (全场第 1, 10.3ms)** | **179,169~180,909 ent/s (11.1ms)** | 11,741~12,567 ent/s *(159~170ms)* | **`FOPEN_CACHE_DIR` 零陷入命中：热/冷层双双领先 GPFS 1.5x~2.0x、领先 JuiceFS 15x！** |
| **`[F7-D]` 负查找 `ENOENT`**<br/>(4k 缺失路径, 16t) | **Epoch 1 真冷** | 12,571 miss/s *(p99 7.30ms)* | **12,257 miss/s** *(p99 6.09ms 最低)* | — | 6,982 miss/s *(p99 6.93ms)* | **97.5% 纯 GPFS 吞吐、全场最低 p99，1.76x JuiceFS (PG)** |
| | **Epoch 2 暖负缓存** | 26,898 miss/s *(p99 3.83ms)* | **61,497 miss/s (全场第 1, p99 2.70ms)** | — | 17,519 miss/s *(p99 4.64ms)* | **Negative Dentry Cache：2.29x 纯 GPFS · 3.51x JuiceFS (PG)！** |

- **冷存根元数据“零分层衰减”实证**：当 2,000~4,000 个小文件全部下沉 S3 并掏空为 0 字节存根后，由于 `< 128B` 的 `user.arc.tier` 内联存放于全闪 GPFS Inode 内部，叠加 `READDIRPLUS` 单路径打开优化与 `cached_ctime_ns` 零 `getxattr` 复用，**`ArcIO (Cold S3 存根)` 的跨节点冷 `stat`（`2,235~2,437/s`）、冷目录树遍历（`2,388~2,730 ent/s`）与冷单大目录 `ls -la`（`2,000~2,224 ent/s`）几乎 100% 追平热层与纯 GPFS 裸盘**，二轮暖 `ls -la` 更飙升至 **`180,909 ent/s`（`11.1ms`）**，彻底打消混闪冷分层拖垮 `find / ls -la` 的顾虑。
- **冷查 vs 暖查的客观权衡**：在“Node A 刚写完、Node B 首次冷读元数据”的场景中，GPFS 需执行跨节点 POSIX 写令牌回收（`mmfsd` 约 `2.0k~2.7k inodes/s`），因此基于中心数据库 SQL 查询的 JuiceFS (PG) 在首轮跨节点冷 `stat` / `readdir` 上更快；而在**暖态高频 `stat`（`68k/s`）、暖态大目录 `ls -la`（`193k ent/s`，15x 领先）、Python `import` 类高频 `ENOENT` 负查找（`61.5k miss/s`，3.5x 领先）以及高并发元数据写（分片 1.5x~7.9x、单目录 13x~18.6x 领先）**上，ArcIO 全面占优。

---

## 3. 单节点 14 项全量基准压测与弹性内存开销（`tests/run_perf_suite.sh`）

### 3.1 单节点 14 项全场景对比（`async_engine=io_uring`, `gn-10-243-145-105`）

| 测试项 | 纯 GPFS | **ArcIO (`v0.1.0-rc9`)** | JuiceFS (`shared-juice`) | ArcIO 领先优势 |
| :--- | ---: | ---: | ---: | :--- |
| **`[1]` 1GiB 单流顺序写** (`bs=1M`, fsync) | 1,790.2 MiB/s | **530.6 MiB/s** | 258.4 MiB/s | **2.05x JuiceFS** *(+40% vs rc4)* |
| **`[2]` 1GiB `O_DIRECT` 直写** (`bs=1M`) | 91.3 MiB/s | **84.7 MiB/s** *(93% GPFS)* | 361.2 MiB/s *(伪 O_DIRECT 内存缓冲)* | 原生语义 `O_DIRECT` 93% 裸盘 |
| **`[3]` 4×512MiB 多流顺序读** (`bs=1M`) | 26,102.5 MiB/s | **7,997.3 MiB/s** | 3,021.8 MiB/s | **2.65x JuiceFS** |
| **`[4]` 4×512MiB `O_DIRECT` 顺序读** | 1,417.2 MiB/s | **1,050.9 MiB/s** *(74% GPFS)* | 2,859.6 MiB/s | 真实绕过页缓存直读 |
| **`[5]` 8×128MiB 多流并发写** (`bs=128K`, fsync) | 4,970.9 MiB/s | **2,301.1 MiB/s** | 1,885.8 MiB/s | **1.22x JuiceFS** *(+44% vs rc4)* |
| **`[6]` 4KB 随机读 (Buffered)** | 1,210,136 IOPS | **61,154 IOPS** (`238.9 MiB/s`) | 824 IOPS (`3.2 MiB/s`) | **74.2x JuiceFS** |
| **`[7]` 4KB `O_DIRECT` 异步随机读** (`iodepth=16`) | 40,161 IOPS | **47,676 IOPS (全场第 1)** | 827 IOPS | **超越纯 GPFS (+18.7%) · 57.6x JuiceFS** |
| **`[8]` 4KB 随机写 (Buffered)** | 42,145 IOPS | **46,024 IOPS (全场第 1)** | 1,087 IOPS | **超越纯 GPFS (+9.2%) · 42.3x JuiceFS** |
| **`[9]` 4KB 70R/30W 混合随机读写** | 87,862 IOPS | **20,418 IOPS** *(14.3k R + 6.2k W)* | 572 IOPS *(394 R + 178 W)* | **35.7x JuiceFS** |
| **`[10]` 4KB 同步随机写** (`fsync=1`) | 911 IOPS | **756 IOPS** *(83% GPFS)* | 289 IOPS | **2.62x JuiceFS** |
| **`[11]` 4,000 × 4KiB 小文件** (16 线程)<br/>`create / stat / read / unlink` | 817 / 5,592 /<br/>3,899 / 1,056 /s | **360 / 4,951 /<br/>4,104 (第 1) / 643 /s** | 120 / 3,948 /<br/>1,746 / 61 /s | `read` **超越纯 GPFS**；`create` **3.0x**、`stat` **1.25x**、`unlink` **10.5x JuiceFS** |
| **`[12]` 2,000 × 64KiB 小文件** (16 线程)<br/>`create / stat / read / unlink` | 539 / 8,811 /<br/>3,980 / 2,217 /s | **398 / 4,687 /<br/>3,847 / 1,089 /s** | 119 / 4,095 /<br/>1,967 / 61 /s | `create` **3.3x**、`stat` **1.14x**、`read` **2.0x**、`unlink` **17.9x JuiceFS** |
| **`[13]` 4KB 暖缓存随机读** (`--invalidate=0`) | 1,090,168 IOPS | **1,953,233 IOPS (全场第 1)** | 820 IOPS | **超越纯 GPFS (1.79x) · 2,382x JuiceFS** |
| **`[14]` 2GiB 暖缓存顺序读** (`--invalidate=0`) | 30,595.4 MiB/s | **30,306.8 MiB/s** *(99.1% GPFS)* | 26,596.7 MiB/s | **29.6 GiB/s · +14% 超越 JuiceFS** |

### 3.2 节点客户端弹性内存与本地缓存盘占用实测

| 指标 | ArcIO (`arcio-node v0.1.0-rc9`) | JuiceFS (`cache=0`) | JuiceFS + NVMe (`100GiB`) |
| :--- | :---: | :---: | :---: |
| **进程复用模型** | **每节点唯一 1 个进程复用全部 PVC** | 每 PVC 独立 Mount Pod | 每 PVC 独立 Mount Pod |
| **启动基线 / 压测后 18s 空闲回落 RSS** | **10.6 MiB 启动 / 11.6~12.2 MiB 回落** *(实测 `VmRSS`)* | ~300 MiB / PVC | ~300 MiB / PVC |
| **高强度全套压测瞬时水位 (`VmHWM`)** | **271~603 MiB** *(整节点弹性池，15s 空闲后自动归还 98%)* | 667.5 MiB *(单 PVC 常驻)* | **1,266.6 MiB** *(单 PVC 常驻)* |
| **压测期间本地 NVMe 占用** | **0 GiB** *(可选 L2 仅用于冷包加速)* | 0 GiB | 27~39 GiB / PVC |
| **单节点 20 PVC 常驻内存估算** | **< 40 MiB (空闲) / < 650 MiB (满载共享)** | **~11~13 GiB** | **~14~25 GiB** |
| **外部元数据数据库** | **无（Zero-DB）** | PostgreSQL / Redis / TiKV | PostgreSQL / Redis / TiKV |

---

## 4. ArcIO 极致性能优化架构方案（`v0.1.0-rc4 → v0.1.0-rc11`）

围绕 FUSE 内核交互路径、用户态写缓冲流水线、元数据无锁并发与零冗余系统调用、以及 S3 冷层并发预取五大维度，本次优化在保持 Linux 5.15 `O_DIRECT` 兼容、零数据库架构与 ~12 MiB 空闲内存的前提下实现了全方位性能飞跃：

| 优化维度 | 关键瓶颈根因 (`v0.1.0-rc4`) | 核心优化架构 (`v0.1.0-rc9 → v0.1.0-rc11`) | 实测提升效果 |
| :--- | :--- | :--- | :--- |
| **1. FUSE 阻塞排他唤醒与句柄直连**<br/>(`session.rs` / `inode.rs` / `sys.rs`) | 每次请求执行 `poll(50ms) + read` 两次系统调用且非排他等待易触发多核唤醒竞争；每次读写需二次检索 `by_nodeid` `DashMap`；BDI 默认 `max_ratio=1`、`read_ahead_kb=8192`。 | `/dev/fuse` 保持严格阻塞直接 `read()`，利用内核 `wait_event_interruptible_exclusive` (`WQ_FLAG_EXCLUSIVE`) **单系统调用精确唤醒唯一 1 个线程**（零惊群），热升级通过 `SIGUSR1` (`SA_RESTART=0`) 无损中断移交；`FileHandle` 直接内联 `Arc<InodeEntry>`；动态写入 `/sys/class/bdi/*/read_ahead_kb=16384` 与 `max_ratio=95`。 | 暖 4KB 随机读升至 **4.28M IOPS (`16.7 GiB/s`)**；`O_DIRECT` 4KB 随机读达 **47,676 IOPS** 反超纯 GPFS。 |
| **2. 零缺页单文件顺序写流水线 + `PageArena` O(1) 4KB 随机页聚合**<br/>(`writebuf.rs` / `fs.rs`) | Linux 5.15 开启内核 `FUSE_WRITEBACK_CACHE` 会直接拒绝 `O_DIRECT` (`-EINVAL`)，而传统同步直写导致 `128KiB` 小写块与 `4KiB` 随机改写逐笔同步穿透 GPFS `i_rwsem`。 | 构建用户态 `InodeWriteBuf`：① **预映射热驻留 `4MiB` `MmapSlab4M` 池**（活跃期零 `MADV_DONTNEED`、零缺页风暴，>30GiB/s L3 拷贝；15s 空闲后后台 Reaper 自动 `munmap` 回收至 ~12MiB RSS）；② **单 Inode 独占 FIFO 顺序刷盘队列**（消除多线程争抢同一 GPFS 文件 `i_rwsem` 锁，8 文件并发走 8 线程）；③ **`PageArena` Slab 承载的 O(1) `HashMap<u64, u32>` 4KiB 随机脏页合并 + 连续段 `pwritev`**；④ **`sync_write_hint` 自适应小块 `fsync=1` 零锁直写旁路**。 | **`[F5-A]` 60s 4KB 随机覆写从 8,476 飙升至 52,230 IOPS（6.16x，反超纯 GPFS）**；**`[F2]` 8 流写从 1,887 跃升至 3,056 MiB/s（+62%，超越 JuiceFS+NVMe 44%）**；`[F1]` 单流写提升至 **499~531 MiB/s**。 |
| **3. 64 分片无锁 Inode 表、SeqLock 配额快照与零系统调用延迟 Open**<br/>(`inode.rs` / `qos.rs` / `fs.rs`) | 全局唯一 `index_lock: Mutex<()>` 串行化 32 线程 `lookup`/`forget`；`QuotaLedger` 使用 `RwLock` 引发多核缓存行写争用；暖缓存重读仍在 `open/close` 上执行 4~5 次 GPFS RPC。 | `InodeTable` 升级为 **64 路分片锁 + 无锁 `lookup_existing` / `forget` 快路径**；`SyncedSnapshot` 升级为**无锁 SeqLock**；栈上 `StackCStr` 与 256B 单次 `getxattr`；新增 **0-syscall `HotLazyRead` 与 `ColdRead` 打开快路径**（配合 `FOPEN_KEEP_CACHE | FOPEN_NOFLUSH` 跳过只读 `FUSE_FLUSH` 并完整保留 VFS 页缓存）。 | `[F3-A]` 暖顺序读达 **10,667 MiB/s**、单节点暖顺序读达 **30.3 GiB/s**；`[11]` 4KB 小文件读达 **4,104/s** 反超纯 GPFS。 |
| **4. 多 IP HTTP/1.1 零拷贝直写 THP Slab 池、渐进 Futex 唤醒与需求优先有界滑动窗口预取**<br/>(`arcio-s3/client.rs` / `cache.rs` / `arcio-fuse/fs.rs`) | `reqwest` 单连接池粘滞单一 RGW IP + `resp.bytes()` 多次大块拷贝；每 `8MiB` 块独立 `mmap/MADV_DONTNEED/munmap` 引发静态 musl 缺页与 TLB shootdown 风暴；未限流的 `4×14=56` 并发预取击穿 Ceph RGW 过载悬崖且抢占需求读。 | ① **`Http1Pool` 多 IP DNS 轮询长连接池 + `RangeStreamSink` 零拷贝 TCP 直写 Slab**（按日缓存 SigV4 派生密钥，断流断点单调续传，HTTPS/chunked 无缝回退 `reqwest`）；② **`ColdSlabPool` 预热复用 `8MiB` `MADV_HUGEPAGE` Slab 池**（活跃期零缺页/零 `munmap`，空闲 15s 自动归还 OS `AnonHugePages=0`）；③ **`LargeChunkSlot` `128KiB` 渐进式 Atomic+Condvar Futex 流式消费**（免 `rt.block_on` 阻塞、边下边读零等待，配合 `u64` 已消费位图优先淘汰）；④ **需求优先（Demand-First）+ 全局并发上限 `24`（`6×8MiB` 窗口）+ `op_open` 预计算 `s3_key`**。 | **`COLD_LARGE` 跨节点冷首读从 `700.7` 飙升至 `2,844~3,513 MiB/s`（5.0x，达裸 RGW 极限 95.7%，全面反超 JuiceFS/JuiceFS+NVMe）**，`p99` 从 `179.3ms` 骤降至 **`13.3~14.5ms`（12.4x~13.5x 降幅）**；冷 `.tar` 小文件 DataLoader 提至 **`1,933 files/s` (`p99 44.2ms`)**；峰值 `VmHWM` 降半至 `~488 MiB`。 |
| **5. 元数据零冗余系统调用快路径**<br/>(`fs.rs` / `inode.rs` / `sys.rs`) | `op_mkdir` 无条件执行 `fchmod` 与未比对 `fchown`；新建 0B 文件未缓存 `ctime` 导致后续 `unlink` 退化为 5-syscall 慢路径；同目录 `op_rename` 额外执行一次 `fstatat`；`READDIRPLUS` 对每个冷目录项串行执行 `fstatat + openat(O_PATH)` 双重路径查找。 | ① **`op_mkdir` 先 `fstat` 按需跳过冗余 `fchown/fchmod`**；② **`op_create` 缓存新建 0B 文件权威 `ctime_ns` 解锁 `op_unlink` 2-syscall 快路径**；③ **`InodeTable::special_parents` 仅追踪符号链接与冷存根**，同目录热文件 `op_rename` 0-syscall 跳过 `fstatat`（并自动探测 `RENAME_NOREPLACE`）；④ **`op_readdir` (`READDIRPLUS`) 先按 `(dev, d_ino)` 命中已追踪 Inode 走 0-路径查找 `fstat(fd)`**，冷缺失走单次 `openat(O_PATH)+fstat(fd)` 消除双重路径查找。 | 16 目录并发 `create_0B`（`5,338/s`）、`rename`（`17,135/s`, `p99 2.01ms`）、`rmdir`（`5,195/s`）**三项超越纯 GPFS**，`mkdir` 提速 +9.5% 达 GPFS 95%；冷/热单大目录 `ls -la` 均逼近纯 GPFS 100%，二轮暖 `ls -la` 飙升至 **`176k~193k ent/s`**，暖 `ENOENT` 负查找达 **`61.5k miss/s`**。 |

---

## 5. POSIX 兼容性与功能验证汇总

| 验证维度 | 测试套件 | 实测结果 | 备注 |
| :--- | :--- | :--- | :--- |
| **Rust 单元与全栈集成** | `cargo test --workspace` & `clippy -D warnings` | **78 / 78 PASS（0 警告）** | 含元数据 `mkdir/0B-unlink/rename/READDIRPLUS` 快路径、HTTP/1.1 断流续传、`LargeChunkSlot` 渐进唤醒与 Slab 回收、`writebuf` 顺序/跨模式覆盖与随机 4KB Oracle 校验、无损 `SIGUSR1` 热移交测试 |
| **边界 POSIX 语义** | [tests/posix_edge_cases.py](../tests/posix_edge_cases.py) | **12 / 12 PASS** | open-unlinked、硬/软链接、`O_APPEND`/`O_EXCL`、原子 rename、`mmap`、`flock`/`fcntl`、xattr 隔离、`fallocate`/`lseek`/`copy_file_range`、SQLite WAL ACID、Git 工作流 |
| **标准 POSIX 合规** | 上游 `pjdfstest`（全量套件） | **全量通过（含 `open/07.t` 25/25 `FUSE_HANDLE_KILLPRIV`）** | 覆盖全部 5 种容器允许文件类型（regular/dir/fifo/socket/symlink）；设备节点 `mknod` 按多租户安全边界返回 `EPERM` |
| **端到端业务功能** | [tests/functional_e2e.sh](../tests/functional_e2e.sh) | **8 / 8 PASS** | CSI 供应、配额与 `csi-resizer` 在线无感扩容、动态 QoS、S3 冷分层与 `user.arc.pin` 钉住、双层回收站、跨节点 RWX、Prometheus/CLI、`.vol_trash` 整卷恢复 |
| **滚动热升级与弹性内存** | `SCM_RIGHTS` 热升级 + 15s 空闲内存回收 | **0 断流 · 空闲 RSS 11.6~12.2 MiB** | 600+ MiB 压测高峰缓冲在空闲 15s 后自动归还宿主机 OS，零内存泄漏 |
