# ArcIO 核心混闪引擎架构设计

本文档详细阐述 **ArcIO** 如何在 Kubernetes 集群内零数据库（Zero-DB / Zero-etcd）组合**现有全闪文件系统 CSI** 与 **S3 对象存储**，实现按 PVC 隔离的底层存储布局、自洽的三态 FUSE I/O 通路、同目录 `.tar` 冷热分层与垃圾回收闭环、星型 `O_DIRECT` 无锁协同协议，以及单节点 `< 32 MiB` 的极致资源控制。

---

## 1. 设计背景与四大极简公理

### 1.1 为什么不采用 JuiceFS 开源版的“外部元数据 DB + 全量对象切片”架构？

当 Kubernetes 集群**已经具备企业级全闪共享文件系统 CSI**（如 CephFS、GPFS / Spectrum Scale、VastData、全闪 NAS）和 **低成本对象存储（S3）** 时，继续使用 JuiceFS 开源版存在三项结构性冗余与痛点：

1. **外部元数据数据库成为单点运维噩梦**：Redis 受限于内存容量且主从切换易丢数据，TiKV / PostgreSQL 在亿级小文件高并发 `create / unlink` 下存在跨网事务延迟高、MVCC 墓碑 Compaction 抖动等问题；一旦 DB 异常，全集群业务 Pod 挂载全部瘫痪。
2. **热数据绕道对象存储造成严重写放大**：JuiceFS 将所有活跃热文件切分为 `4MiB` Block 上传 S3，高频追加写与随机覆写会产生海量碎片对象并依赖后台重型 Compaction，浪费了集群现成全闪文件系统的微秒级原生随机读写能力。
3. **Mount Pod 进程膨胀吞噬宿主机内存**：每节点每 PVC 独立启动一个 `juicefs-mount` 容器，在密集混部数十个 PVC 的 GPU/CPU 节点上动辄消耗十余 GB 内存，且私有对象切片在元数据 DB 损坏后无法离线自救。

### 1.2 ArcIO 的四大极简设计公理

1. **全闪 Backing PVC 即唯一元数据与热数据底座（Zero-DB）**：直接挂载现有全闪 CSI 提供的共享 `ReadWriteMany` PVC（`/mnt/flash`）承载 100% 目录树 Inode 与活跃热文件；10 亿个已冷化掏空的空壳 Inode 仅占用约 `1~2 TiB` 全闪空间，后端 S3 仅作为纯异步冷数据卸载层。
2. **治理边界 100% 对齐 Kubernetes PVC（`vol_id`）**：每个业务 PVC 对应底层唯一隔离目录 `/mnt/flash/volumes/<vol_id>/`。无跨 PVC 嵌套策略树、无复杂的 UID 段位映射，所有配额、限流、冷化打包、S3 前缀与监控均按 `vol_id` 天然分片，`O(1)` 直接寻址。
3. **三态 I/O 职责正交与内核极限压榨**：未限流且配额充裕的热文件**读写双开 `FUSE Passthrough` 内核直通**（配合活跃写句柄异步 `fstat` 采样计费）；临近满额或配置了 Data QoS 的文件自动切入用户态 `splice` 零拷贝管道（字节级严控配额与限速，且 100% 兼容 `mmap`）；冷存根文件走流式 `Range GET` 直返与本机弹性内存整包预取；控制面在 Linux 6.12+ 自动启用 `fuse-over-io-uring` Per-CPU 无锁队列消除小文件元数据切换税。
4. **自包含未压缩 `.tar` 冷归档**：按同父目录局部性将冷小文件拼装为标准未压缩 `64MiB .tar` 对象存入 S3；既支持单次 HTTP `Range` 随机直读，又支持在极端灾难下用标准 Linux `tar -xf` 离线无损解包。

---

## 2. 物理存储布局与扩展属性契约

### 2.1 全闪 Backing PVC（`/mnt/flash`）目录布局

`/mnt/flash` 由 K8s 自动挂载至 `arcio-controller` 与 `arcio-node` 容器的 **私有挂载命名空间（Private Mount Namespace）** 内，宿主机根路径与业务 Pod 均无法直接触及：

```text
/mnt/flash/                                     # 来自集群现有全闪 CSI 的共享 RWX 底座 PVC (强制 noatime 挂载)
├── .arc_ctrl/                                  # 极简无锁统计与包账本区（0 跨机文件锁 · 0 配置轮询 JSON）
│   ├── stats/
│   │   ├── cluster_summary.bin                 # Controller Leader 每 2s 汇总写出的全局各 PVC 用量单文件
│   │   ├── baseline.slot                       # 在线无阻塞配额对账（reconcile）校准基线
│   │   └── node_<node_name>.slot               # 每台宿主机每 2s O_DIRECT 独占覆写的 PVC 增量统计槽
│   └── blobs/
│       └── <vol_id>/                           # 按 PVC 严格物理隔离的 S3 冷对象（.tar 包与冷大文件）引用账本
│           ├── inflight/<blob_id>.inflight     # 上传前按对象预登记的独立标记（防节点断电残留孤儿对象，兼容旧版 inflight.log）
│           ├── meta/<blob_id>.meta             # JSON 对象元数据（blob_id, s3_key, kind, total_bytes, created_at_secs, member_paths）
│           └── ref_deltas_<node>_YYYYMMDD.log  # 各节点按日轮转无锁追加的引用增减记录（克隆 +len / 删改释放 -len）
│
├── volumes/                                    # 活跃业务 PVC 数据区（vol_id 直接采用 ${ns}-${pvc}-${pv} 可读命名）
│   └── <vol_id>/                               # FUSE 会话通过 openat2(RESOLVE_IN_ROOT) 严格锁死此边界
│       ├── .meta.json                          # 静态卷标识（记录 16B vol_uuid、原 ns/pvc 及跨重命名恢复的 storage_id）
│       ├── data/                               # 暴露给业务 Pod 的根目录 "/"（内置虚拟只读面板 "/.arc_stats"）
│       └── .trash/                             # 暴露给业务 Pod 的 "/.trash" 文件级自助回收站
│
└── .vol_trash/                                 # PVC 整卷软删除回收站（防误执行 kubectl delete pvc）
    └── <vol_id>_<deleted_unix_ts>_<uuid6>/
```

### 2.2 后端对象存储（S3）键空间布局

所有下沉至 S3 的对象统一按配置前缀 `<prefix>`（默认 `arcio/`）与 `storage_id`（默认即 `vol_id`）严格分区：
* **小文件聚合包（`< 16 MiB` 同目录聚合）**：`s3://<bucket>/<prefix>volumes/<storage_id>/packs/<yyyy-mm>/p_<uuid12>.tar`
* **冷大文件（`>= 16 MiB` 独立对象）**：`s3://<bucket>/<prefix>volumes/<storage_id>/large/l_<uuid12>`

> **前缀隔离核心收益**：当某个已删除 PVC 在 `.vol_trash` 度过保留期需要彻底物理销毁时，只需按 `volumes/<vol_id>/` 前缀批量删除 S3 对象并移除本地目录即可，**0 跨 PVC 引用耦合、0 孤儿对象泄漏**。

### 2.3 极简 Inode 扩展属性（`xattr`）与虚拟状态文件契约

由于配额和 QoS 均绑定在 PVC 挂载会话上下文上，全系统仅需在底层全闪 Inode 上使用 **1 个核心物理扩展属性**（总长 `< 128 Bytes`，现代全闪文件系统直接内联于 Inode 内部，0 额外磁盘寻道），同时提供**零工具依赖的虚拟状态文件 `/.arc_stats`** 供精简业务容器直接 `cat` 自查：

> **零 `getxattr` 热路径短路法则**：`Tiering Worker` 从不下沉 `0` 字节空文件，且所有已下沉冷存根均执行过 `ftruncate(0)`（底层全闪真实物理 `st_size == 0`）。因此 `arcio-node` 在 `lookup / getattr / readdirplus / open` 时直接检查底层 `stat.st_size`——**只要 `st_size > 0` 即 100% 必为热文件，直接跳过 `getxattr("user.arc.tier")` 调用**（仅在 `st_size == 0` 时查询一次并缓存结果；若极小概率在冷化崩溃瞬间残留了 `st_size > 0` 且带 `tier` 属性的半成品，下次写打开或冷化重扫时自动幂等清理），一举砍掉 99% 的跨网扩展属性查询 RPC。

| 接口 / 属性名 | 类别 | 示例值 / 用法 | 语义说明 |
| :--- | :---: | :--- | :--- |
| `user.arc.tier` | 物理持久化 | `pack://p_9f8a.tar?off=512&len=14200&sz=14200&xxh3=9a8f12c4`<br/>`large://10a4_1?sz=536870912&xxh3=7c1e00b2`<br/>`ext://s3://lake-bkt/key?sz=104857600` | 存在此属性且底层物理块为 0 表示文件处于 **COLD（冷存根态）**：`pack://` 与 `large://` 受 `blobs/<vol_id>/` 引用账本与 GC 纳管；**`ext://` 表示 `import-s3` 挂载的外部只读数据湖对象（本地删除存根时绝不删除外部桶原对象）** |
| `user.arc.pin` | 物理持久化（可选） | `"1"` | 标记文件或子目录**永驻全闪层**，后台冷化扫描直接跳过 |
| **`/.arc_stats`** | **FUSE 虚拟只读文件** | **`cat /mnt/data/.arc_stats`**（无需安装 `attr` 包） | **容器内零依赖实时面板**（可读文本/JSON）：展示当前 PVC 三元配额进度、各存储层（`flash/ram/nvme/s3`）命中率、生效 QoS 与**累计被限流秒数**、I/O 引擎模式（`io_profile` / `wronly_direct_io` / `usrbio_active`）及 `warmup` 实时百分比 |
| **`/.arc_usrbio`** | **FUSE 虚拟节点本地 Socket** | **`arcctl bench-usrbio --mount /mnt/data`** / USRBIO 客户端连接 | **零 FUSE 数据面高速通道入口**（仅驻留本机内核 VFS Inode `ARC_USRBIO_NODEID=4`，**不落盘底层全闪**，多节点 RWX 零冲突；挂载路径超 108B 时通过 `/proc/self/fd/<dirfd>/.arc_usrbio` 绑定） |
| `user.arc.stat` | FUSE 虚拟只读 | `tier=COLD_PACK,size=14200,cached_in_ram=true` | 容器内查询单个文件的精确存储层级与本地缓存命中状态，不落盘 |
| `user.arc.warmup` | FUSE 虚拟触发 | `setfattr -n user.arc.warmup -v "1" <dir>` | 容器或 `initContainer` 内免管理面权限触发目录异步并发预热，不落盘 |

---

## 3. 自洽的三态 FUSE I/O 通路设计

为同时达成“热数据**读写（含 4KB 随机写 + `fsync`）均跑出 98%+ 全闪裸性能**”、“满额边界与限流配额零误差”、“PyTorch `mmap` 与标准 Linux 工具 100% 兼容”，`arcio-node` 将文件打开后的 I/O 严格划分为三条正交通路：

```mermaid
flowchart LR
    OPEN["Pod 发起 open(file, flags)"] --> IS_COLD{"存在 user.arc.tier<br/>(冷存根文件)?"}

    IS_COLD -->|"否 (全闪热文件)"| CAN_PT{"未配对应方向 Data QoS<br/>且(只读 或 剩余配额大于 4GiB)?"}
    CAN_PT -->|"是 (覆盖 95%+ 常规热读写)"| PATH1["通路一：读写双开 FUSE Passthrough<br/>内核 VFS 直通底层 /mnt/flash fd (0 用户态陷入)<br/>可写直通句柄每 200ms + close 时 fstat 采样计配额"]
    CAN_PT -->|"否 (已配 Data QoS 或 剩余配额不超 4GiB)"| PATH2["通路二：FUSE 页缓存 + splice() 严控代理<br/>逐笔精确扣减 PVC Quota 与 QoS 令牌桶<br/>禁开 DIRECT_IO，100% 兼容 mmap"]

    IS_COLD -->|"是 (S3 冷存根)"| IS_WRITE{"写模式打开<br/>(O_WRONLY / O_RDWR / TRUNC)?"}
    IS_WRITE -->|"否 (只读访问)"| PATH3A["通路三(读)：L1 内存池 / 可选 L2 本地 NVMe / S3 条带化流式读<br/>不回刷共享全闪 · 连续命中 2 个以上小文件触发 64MiB .tar 预取<br/>拦截 FUSE_LSEEK 防稀疏洞误判"]
    IS_WRITE -->|"是 (改写冷文件)"| PATH3B["通路三(写)：无锁崩溃安全写时转热<br/>O_TRUNC 直接删存根；局部写拉回同目录临时文件后原子 rename<br/>转热后按条件进入通路一或通路二"]
```

### 3.1 通路一：热文件读写双直通（Read/Write `FUSE Passthrough` + 异步 `fstat` 配额采样）

* **读写双开内核零拷贝**：
  * **只读打开（`O_RDONLY`）**：只要所属 PVC 未配置 `read-bw / data-iops` 上限，立即激活 `FUSE Passthrough`。
  * **可写打开（`O_WRONLY / O_RDWR`）**：只要所属 PVC 未配置 `write-bw / data-iops` 上限，且该 PVC **当前剩余逻辑配额大于安全窗口**（默认 `remaining > max(4 GiB, 5% * logical_quota)`），**同样激活内核 `FUSE Passthrough`**！
  * 激活后调用 Linux 6.9+ `ioctl(fuse_fd, FUSE_DEV_IOC_BACKING_OPEN, &map)` 绑定底层句柄，后续所有 `read()`、`write()`、`fsync()` 与读写 `mmap()` 100% 在内核 VFS 层直达底层全闪客户端——**彻底消除传统 FUSE 在 4KB 高频随机写与 Checkpoint 大块落盘时的内核↔用户态上下文切换损耗**。
* **可写直通期间的配额精确追踪与边界自动降级**：
  * 内核 `FUSE Passthrough` 写入时会实时更新底层全闪 Inode 的 `st_size` 与 `st_blocks`。`arcio-node` 将本机当前处于“可写 Passthrough 打开态”的活跃底层 FD 注册进轻量采样表，由后台协程每 **`200ms`**（以及文件关闭 `FUSE_RELEASE` 瞬间）执行内存级 `fstat(backing_fd)` 计算字节增量并原子累加至 PVC 配额账本。
  * 一旦某 PVC 剩余逻辑配额跌破 `4 GiB`（或进入 `>= 95%` 满额 Lease 收紧期），或管理员在线添加了 `write-bw / data-iops` 限速注解，`arcio-node` 立即将后续新打开的可写句柄自动切入**通路二（`splice()` 严控代理）**，兼顾日常 98%+ 原生写性能与满额红线安全。
* **叠层深度自动探测回退**：若集群底层全闪 CSI 本身也是用户态 FUSE 挂载（如 `ceph-fuse`），触发 Linux VFS `FILESYSTEM_MAX_STACK_DEPTH (2)` 限制时，`arcio-node` 在启动自检阶段自动探测并平滑回退至通路二内核管道 `splice()` 零拷贝转发，无需人工干预。
* **防后台冷化并发截断（`SIGBUS` 防护）**：处于活跃打开状态的热文件在底层句柄上持有非阻塞 **Open File Description 锁（`fcntl(fd, F_OFD_SETLK, F_RDLCK)`）**；后台冷化协程在执行 `ftruncate(fd, 0)` 掏空前必须先尝试获取非阻塞排他写锁（`F_WRLCK`），若发现文件正在被本机或异机打开则自动跳过，彻底杜绝在途直通读写或 `mmap` 被截断。
* **全通路系统调用与拷贝卸载加速**：
  * **`FOPEN_NOFLUSH` 零阻塞关闭**：`FUSE_OPEN` 统一置位 `FOPEN_NOFLUSH`，砍掉业务进程每次 `close(fd)` 触发的同步阻塞 `FUSE_FLUSH` 陷入（刷盘与配额结算由内核直通/`fsync` 与异步 `FUSE_RELEASE` 完成），海量小文件连续开闭吞吐提升 25%\~40%。
  * **`1 MiB` 大帧与预读窗口**：FUSE 挂载协商 `max_pages = 256`（单次请求上限从默认 `128 KiB` 提升至 `1 MiB`），并将挂载点内核 `bdi/read_ahead_kb` 自动调优至 `4~16 MiB`。
  * **`FUSE_COPY_FILE_RANGE` / `FICLONE` 服务端拷贝与秒级零拷贝克隆（`cp --reflink`）**：
    * **热文件克隆**：直接下推底层 `/mnt/flash` 的 `ioctl(FICLONE)`（支持 Reflink 的全闪瞬时零空间克隆）或服务端 `copy_file_range`（零宿主机网卡流量）；
    * **冷存根文件零拷贝克隆（无需快照状态机）**：克隆已下沉的冷文件（含 `pack://` 小文件与 `large://` 大对象）或百 TB 冷数据集目录时，**0 S3 下载、0 S3 拷贝**——仅在本地新建 `0` 字节空壳 Inode 复制原文件的 `user.arc.tier` 属性，同步累加该 PVC 的 `logical_used`、`s3_used` 与 `inodes_used`（防无限克隆配额放大，而 `flash_used` 与物理 S3 增量为 `0`），并向 `blobs/<storage_id>/ref_deltas_<node>_YYYYMMDD.log` 顺序追加一条引用增量 `<blob_id> +<len>`（任一克隆副本后续被删或写时转热仅扣减 `-<len>`，直至对象净存活字节归零才删除 S3 对象），容器内执行 `cp -r --reflink=auto src_dir exp_dir` 即可秒级拉出独立可写实验副本。

### 3.2 通路二：限流、满额收紧期与 Linux `< 6.9` 用户态 FUSE 极速代理

* **准入时机**：当宿主机内核尚不支持 `FUSE Passthrough`（如 Linux `5.15`），或文件所属 PVC 配置了对应方向的 Data QoS（`read-bw / write-bw / data-iops`），或可写打开时 PVC 已处于临近满额的配额收紧窗口（剩余 `<= 4 GiB` 或全局已用 `>= 95%`）时启用。
* **借鉴 3FS 的零拷贝写流水线与按需 I/O 策略**：
  1. **零拷贝 `MmapInBuf` 换页 + `4 MiB` `pwritev` + `PageArena` `io_uring` 批量刷盘**：FUSE worker 使用页对齐可复用 `MmapInBuf`（`1 MiB + 64 KiB`）；`>= 256 KiB` 顺序写直接 **0-byte 拷贝转移所有权**至 `InodeWriteBuf::owned_chunks`，聚合成 `4 MiB` `pwritev` 由单文件独占后台刷盘线程异步写入底层全闪；对 Linux `max_pages=256` 拆出的非页对齐 `<= 64 KiB` 连续尾部直接原地拼回前块预留尾部消除同步停顿；4KB 随机覆写由 `PageArena` 在 `4 MiB` Slab 内 O(1) 合并并通过 `io_uring` `IORING_OP_WRITEV` 批量提交；后台 `periodic_sync`（默认 `2000ms`）异步刷盘削平 `close/fsync` 尾延迟。
  2. **自动 `O_WRONLY` `FOPEN_DIRECT_IO` 与 `mmap` 兼容平衡**：Linux 禁止对 `O_WRONLY` 句柄调用 `mmap`（返回 `-EACCES`），因此默认模式自动对 `O_WRONLY` 热写句柄（覆盖 `cp`、`tar -xf`、`dd`、`torch.save` 等）在 FUSE 侧启用 `FOPEN_DIRECT_IO | FOPEN_PARALLEL_DIRECT_WRITES`，跳过内核 `fuse_fill_write_pages` 的 256×4KB 缺页与前景拷贝（底层全闪仍走异步 `writebuf`），单流写实测跃升至 **`1,269~1,424 MiB/s`**；而 `O_RDWR` 句柄默认保持 `FOPEN_KEEP_CACHE` 以 100% 兼容 `mmap(MAP_SHARED)` 与 SQLite WAL（跨节点暖 4KB 随机读达 **`4.37M IOPS / 17.1 GiB/s`**、暖顺序读达 **`10.8 GiB/s`**）。
  3. **per-PVC `io-profile: stream-direct` 与 `writeback-cache` 策略**：对无需 `mmap(MAP_SHARED)` 的高吞吐 Checkpoint/流式写入 PVC，支持在线热切换 `arcio.io/io-profile: "stream-direct"` 对 `O_RDWR` 亦开启 `FOPEN_DIRECT_IO`（实测 8 路并发写达 **`5,418 MiB/s`、e2e `2,730 MiB/s` 反超纯 GPFS 且 `p99 383 us`**，单流 `fio` 提升 `+81%` 至 **`906 MiB/s`**）；亦支持通过 `arcio.io/writeback-cache: "true"` 按卷启用内核 `FUSE_WRITEBACK_CACHE`（默认关闭以规避 `O_DIRECT` `-EINVAL` 与 `BDI_CAP_STRICTLIMIT` 写回抖动）。实测细节见 [docs/benchmarks.md](benchmarks.md)。

### 3.3 通路三：冷存根流式读取、L1 内存预取、可选 L2 本地 NVMe 缓存与稀疏防护

1. **冷读零全闪写放大 + 条带化并发预读**：
   * 读取冷存根文件时数据直返应用缓冲区，**不回写共享 `/mnt/flash`、不加跨机锁**，冷扫描不会挤占昂贵的全闪热配额。
   * **多 IP 负载均衡与大文件条带预取**：S3 客户端内置多 IP 轮询的零拷贝 HTTP/1.1 预分配 Slab 连接池（与通用控制面 HTTP/2 连接池）；对冷大文件顺序读取自动启用 **`8 MiB` 分块与 `3 -> 6` 块（最多 `48 MiB`）滑动窗口并发 `Range GET` 预取**（全局默认 24 并发），单文件与多流冷读均可高效打满宿主机高带宽网卡。
2. **根除稀疏空洞全零损坏陷阱（`FUSE_LSEEK` + 虚拟 `st_blocks`）**：
   * 冷存根在底层全闪被 `ftruncate(0)` 后实际物理块为 0，而 `getattr` 返回原逻辑大小 `st_size = sz`。
   * 若不加处理，标准工具（`cp`、`tar`、`rsync`）检测到 `st_blocks == 0 && st_size > 0` 会调用 `lseek(fd, 0, SEEK_DATA)` 探测数据区，底层空文件返回 `-ENXIO` 会使工具误判整文件为全零稀疏空洞，从而跳过 `read()` 直接生成全零坏文件。
   * **ArcIO 修复机制**：`getattr` 对冷存根统一按 `(sz + 511) / 512` 虚拟上报 `st_blocks`（真实全闪占用通过监控与 `user.arc.stat` 暴露），并**显式拦截 `FUSE_LSEEK`**，对冷存根始终报告 `[0, sz)` 区间为 `SEEK_DATA`。
3. **同目录 `.tar` 自适应 L1 内存整包预取 + 可选 L2 本地 NVMe 只读缓存**：
   * **顺序度检测器（Sequential Detector）**：某父目录下的首次孤立冷小文件读取仅发送精准字节区间 `Range: bytes=off-(off+len-1)`；一旦 `10s` 滑动窗口内同一父目录连续命中 `>= 2` 个冷小文件，立即异步用 **1 次 S3 GET** 将整个 `64MiB .tar` 拉入本机 **L1 弹性内存预取池**，后续数千相邻小文件（打包时已按目录序排列）**100% 在本机内存以 `0.01ms` 顺序命中返回**。
   * **可选宿主机本地 NVMe L2 不可变环形块缓存（零一致性代价）**：由于下沉至 S3 的 `.tar` 包与冷大对象均以唯一 UUID / 代次命名、**内容 100% 永久不可变（Content-Immutable）**，当 GPU/计算节点配置了本地闲置 NVMe 缓存目录时，从 L1 内存池淘汰的冷包/冷块通过 `NvmeRingStore` 写入单一预分配的 `arcio_l2_ring.dat` 环形文件（4096B 对齐 `O_DIRECT` + `io_uring`，消除每对象小文件 ext4 元数据风暴与宿主机页缓存污染；附带 XXH3-64 校验、重启索引自恢复与无锁乐观 `seq_no` 防撕裂读）——**无需任何跨节点缓存失效协议、宕机随时丢弃无损、不占一分共享全闪 `flash_quota`**，使百 GB\~数 TB 冷数据集从第 2 个训练 Epoch 起直接跑出本机 PCIe NVMe 极速。
4. **无锁崩溃安全写时转热（Crash-Atomic CoW Hydration）**：
   * 若以 `O_TRUNC` 打开覆写：直接移除 `user.arc.tier` 属性并登记旧包失效墓碑，瞬间转为普通全闪热文件（`0` S3 下载）；
   * 若为局部随机改写（`O_RDWR` 无 `O_TRUNC`）：**不依赖底层跨机文件锁、不原地半写空壳文件**，而是在同目录创建隐藏临时文件 `.arc_tmp.<uuid>`，从 S3（或本机 L1/L2 缓存）拉回完整数据合并本次写入、核对 `XXH3-64` 并复制原权限属主（不含 `user.arc.tier`），完成后执行单次**原子 `rename(.arc_tmp.<uuid>, target)`** 覆盖原冷存根并记入旧包墓碑——水合期间绝不阻塞异机并发冷读，且节点中途断电原冷存根 100% 完好无损。

### 3.4 K8s 原生 USRBIO 共享内存环形队列高速通道（`/.arc_usrbio`）

面向极致单流 Checkpoint 落盘与 AI DataLoader 零内核拷贝读取场景，ArcIO 借鉴 DeepSeek 3FS `USRBIO` 提供**免 Sidecar、免额外 hostPath 的 K8s 原生零 FUSE 数据通道**：

* **挂载点内零配置发现**：每个 ArcIO 挂载卷在根目录暴露隐藏节点本地虚拟 Unix Socket `<mountpoint>/.arc_usrbio`（仅存在于 FUSE 内存态，不落盘共享全闪，跨节点无冲突，并通过 `/proc/self/fd/<dirfd>/.arc_usrbio` 透明兼容超长 Kubelet CSI 路径）。
* **共享内存无锁 SQ/CQ 环形队列 + `io_uring` 批提交**：业务容器连接后通过 `SCM_RIGHTS` 传递 `ring_memfd`（缓存行对齐无锁 SQ/CQ 头）、`data_memfd`（上限 `256 MiB`，内存记入业务 Pod cgroup）与 `sq/cq eventfd`；`OPEN/CLOSE` 控制面严格校验 `openat2(RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS)` 与 `SO_PEERCRED` 权限；数据面 `READ/WRITE/FSYNC` 100% 绕过 `/dev/fuse` 与内核 FUSE 页缓存，多队列请求通过 `UringRing::submit_rw_batch` 单次 `io_uring_enter` 批提交至底层全闪（同时完整执行 Quota、QoS 与 S3 冷分层读取）。
* **实测收益（`bz1-dev1` Linux 5.15）**：6 GiB 单流写（`bs=1M`, `fsync`）在 `qd=1` 即达 **`1,542.8 MiB/s`（e2e `1,538.5 MiB/s`）**、`qd=8` 达 **`1,995.2 MiB/s`（e2e `1,986.7 MiB/s`，端到端反超纯 GPFS `+44.5%`、较原 FUSE e2e 提升 `4.43x`）**，`qd=8` 顺序读达 **`3,928.6 MiB/s`**。

---

## 4. S3 冷化打包流水线与无数据库 GC 闭环

### 4.1 单卷单一冷化责任节点、零 `atime` 热度追踪与原子掏空

* **每 PVC 唯一冷化责任节点（Single Tiering Owner）**：为彻底杜绝 RWX 共享 PVC 被数十台挂载节点重复扫盘与重复打包上传 S3，`ReadWriteOnce` 卷固定由其挂载节点负责后台冷化，`ReadWriteMany` 卷由 `arcio-controller` 在当前活跃挂载节点中指派**唯一 1 台责任节点**运行该卷的 `Tiering Worker`（责任节点卸载该卷时自动漂移至其余活跃节点）。
* **底座强制 `noatime` + 内存时间轮布隆过滤器**：为消除“每次读热文件触发底层全闪 MDS 落盘更新 `atime`”的元数据写风暴，`/mnt/flash` 底座强制以 **`noatime`** 挂载；`arcio-node` 在 `FUSE_OPEN` 时通过内存无锁 **时间轮布隆过滤器（Time-Wheel Bloom Filter，如每 6 小时一个 `2 MiB` Bitset）** 记录近期被访问过的 `inode_hash`。
* **冷化触发条件**（跳过打了 `user.arc.pin="1"` 或小于 `pinMaxFileSize` 如 `16KiB` 的元数据索引文件）：
  * 文件位于 `/.trash` 或 `.vol_trash` 回收站内满 `10 分钟`（**最高优先级**，释放回收站占用的全闪块）；
  * 该 PVC 当前全闪物理用量超过 `flash_quota` 高水位（优先淘汰未命中近期时间轮 Bitset 的温冷文件）；
  * 文件未命中过去 `coolAfter`（如 `72h`）的所有时间轮 Bitset 且 `mtime` 超过该阈值。

```mermaid
sequenceDiagram
    participant W as Tiering Owner (单卷唯一冷化协程)
    participant F as /mnt/flash (全闪底座 PVC · noatime)
    participant S3 as S3 对象存储

    W->>F: 1. 预写入 blobs/{storage_id}/inflight/{blob_id}.inflight 标记待上传 s3_key
    W->>F: 2. 按目录序读取同父目录 16MiB 以下冷小文件，拼装 64MiB 未压缩 .tar 并计算 XXH3-64 (大文件直传 large/)
    Note over W,S3: .tar 内每文件数据区天然 512B 对齐，记录 {off, len, sz, xxh3}
    W->>S3: 3. PUT s3://{bucket}/{prefix}volumes/{storage_id}/packs/{pack_id}.tar
    W->>F: 4. 原子提交 blobs/{storage_id}/meta/{blob_id}.meta 并校验删除 .inflight 标记
    W->>F: 5. 尝试非阻塞 F_OFD_SETLK 写锁，严格核对 (dev, ino, size, mtime, ctime) 未变
    W->>F: 6. 写入 user.arc.tier="pack://..." 后调用 ftruncate(fd, 0) 瞬间释放 100% 全闪块
    Note over W,F: 若步骤 5 发现文件正被打开或上传期间内容被改写，自动跳过掏空并将该片段记入 ref_deltas 扣减
```

### 4.2 无数据库 S3 统一垃圾回收与防“尾文件钉死”

无需引入外部 KV 数据库记录反向索引，仅靠 `/mnt/flash/.arc_ctrl/blobs/<vol_id>/` 下的轻量账本即可统一完成 `.tar` 聚合包与 `large/` 冷大对象的 100% 闭环 GC（注：`ext://` 外部导入只读存根不纳入 S3 删除 GC，严防误删外部数据湖对象）：

1. **崩溃孤儿对象清理**：若某 PVC 的冷化责任节点意外断电或发生漂移，`arcio-controller` 扫描 `blobs/<storage_id>/inflight/<blob_id>.inflight`（兼容旧版 `inflight.log`）中超过宽限期且未生成对应 `.meta` 的 `s3_key`，原子抢占标记并执行幂等 `DeleteObject` 清理半成品对象。
2. **无锁引用增减追加**：当 `pack://` 或 `large://` 冷存根被零拷贝克隆（`+<bytes>`），或从回收站到期物理删除、因写时转热脱离冷态（`-<bytes>`）时，执行节点向自己专属的按日轮转日志 `ref_deltas_<node>_YYYYMMDD.log` 顺序追加一条变更记录（多机 0 锁竞争）。
3. **整包/大对象释放与尾文件重打包（Tail-Pinning GC）**：
   * `arcio-controller` 后台每分钟读取并折叠各 PVC 的引用变更日志，计算每个 `blob_id` 的当前净存活引用字节 `live_ref_bytes = total_bytes + sum(deltas)`：
   * **引用归零清空（`live_ref_bytes <= 0`）**：所有原始文件及克隆副本均已删除或转热，直接异步调用 S3 `DeleteObject` 并删除 `<blob_id>.meta`（业务删除整个旧数据集或实验分支目录时绝大多数对象直接命中此快路径，0 搬运开销）；
   * **尾文件钉死回收（`.tar` 包 `live_ratio < 15%` 且包龄 `> 7 天`）**：针对同目录删改了 90% 文件、仅剩个别小文件钉住整个 `64MiB` 包的情况，由该卷冷化责任节点按包内原路径核对存活冷存根，将其流式重打入新包、原子替换 `user.arc.tier` 并向旧包追加 `-<len>` 引用扣减——**仅当旧包 `live_ref_bytes` 最终归零时才删除旧 `64MiB` 对象**（即便包内个别文件曾被 `mv` 或克隆至其他目录也绝不会发生误删 404）。

---

## 5. 星型两级 `O_DIRECT` 无锁协同协议（千节点 $O(N)$ 收敛）

为在多台 K8s 节点间同步 RWX PVC 的全局容量水位与监控指标，同时避免“千台节点每秒互读 1,000 个槽位文件”造成 $O(N^2)$（每秒百万次）底层全闪元数据与缓存失效风暴，ArcIO 采用**星型单向汇聚协议**：

1. **节点独占单写（`Node -> node_<name>.slot`）**：
   * 每台 `arcio-node` 每 `2 秒` 使用 **`O_DIRECT`（4KB 扇区对齐）** 覆写自身专属的 `.arc_ctrl/stats/node_<name>.slot`（跨节点 0 写锁竞争）。
   * **防跨网撕裂帧结构**：网络文件系统不具备单机内存 SeqLock 原子性，因此槽位文件采用**头尾双序号 + 整体校验和**包络：
     ```c
     struct NodeSlotFrameHeader {
         uint32_t magic;          // 0x41524353 ("ARCS")
         uint32_t version;        // 2
         uint64_t seq_no;         // 单调递增帧序号
         uint64_t timestamp_ms;   // 节点活跃心跳时间戳
         uint32_t volume_count;   // 本节点活跃或累计变更 PVC 条目数
         uint32_t reserved;       // 0
     };
     // 紧跟 volume_count 个 PvcStatDelta { vol_uuid[16], baseline_epoch, logical_delta, flash_delta, s3_delta, trash_delta, inode_delta, io_counters... }
     struct NodeSlotFrameFooter {
         uint64_t seq_no_mirror;  // 必须严格等于 Header.seq_no
         uint64_t xxh3_checksum;  // Header + Payload 的 XXH3-64 摘要
     };
     ```
     读取方仅在 `Header.seq_no == Footer.seq_no_mirror` 且 `xxh3_checksum` 校验通过时采纳该帧，彻底免疫跨 4KB 页撕裂读与陈旧缓存。
2. **控制器单点汇总（`Controller Leader -> cluster_summary.bin`，零文件锁选主）**：
   * 直接复用 `arcio-controller` 原生的 Kubernetes `coordination.k8s.io/v1 Lease` 选主机制（**无需在底层文件系统维护任何跨机 `fcntl/flock` 选主锁**）：Leader 副本每 `2 秒` 以 `O_DIRECT` 读取所有存活节点的 `node_*.slot`，叠加 `baseline.slot` 后生成紧凑的全局汇总文件 `cluster_summary.bin`（写临时文件 + 原子 `rename` 发布）。
3. **节点单读收敛（`Node <- cluster_summary.bin`）**：
   * 只有挂载了 `ReadWriteMany` PVC 的 `arcio-node` 每 `2 秒` 读取 **`cluster_summary.bin` 这唯一 1 个文件**即可获知全局各 PVC 的最新配额水位；在 1,000 节点集群下，底层全闪每秒跨机槽位读操作恒定为 **`<= 1,000 次/秒`**。

---

## 6. 极致资源开销与元数据性能优化（基线 `< 32 MiB`）

1. **单宿主机单进程多 PVC 多路复用**：
   * 告别“每 PVC 一个 FUSE Mount Pod”。一台宿主机无论挂载了 1 个还是 80 个 ArcIO PVC，永远只运行**唯一一个 `arcio-node` Rust 进程**，共享同一套 Tokio / `io_uring` 线程池与 S3 HTTP/2 连接池。
2. **弹性自归还预取内存池（`MADV_DONTNEED`）**：
   * 冷小文件 `64MiB .tar` 内存预取池采用 `mmap(MAP_ANONYMOUS)` 按块分配；当某预取块空闲超过 `30 秒` 或容器内存接近 cgroup 软上限时，立即调用 `madvise(addr, len, MADV_DONTNEED)` **将物理内存页即时归还操作系统内核**，空闲时内存池物理占用为 `0`。
3. **紧凑 Slab Arena 与有界底层句柄池**：
   * 用户态不缓存全量目录树（交由内核 VFS Dcache 按内存水位自动管理），仅在预分配 Slab Arena 中维护活跃 `InodeEntry`（每条目压缩至 `64 Bytes`，打开 10 万文件仅需 `6.4 MiB`），并对底层 `/mnt/flash` 缓存的打开 FD 设软上限（如 `16,384`）按 Clock-LRU 自动回收。
4. **`fuse-over-io-uring` 无锁共享内存通道与元数据全特性加速**：
   * **Per-CPU 无锁元数据通道（Linux 6.12+ 自适应启用）**：传统 `/dev/fuse` 字符设备在高并发小文件 `create / unlink / stat` 时受制于单队列 `fuse_iqueue` 自旋锁竞争与跨 CPU 核线程唤醒开销。`arcio-node` 启动时自动探测宿主机内核能力：在 Linux 6.12+ 内核上优先启用 **`FUSE over io_uring`**（`IORING_OP_URING_CMD` + `IORING_SETUP_COOP_TASKRUN`），为每个 CPU 核建立独立的内核↔用户态共享内存无锁 SQ/CQ 队列，业务容器发起的元数据请求在同核直达 `arcd` 异步 Worker，使未缓存小文件并发元数据 OPS **提升 2\~3 倍、P99 尾延迟降低 60%**（在 Linux 6.1\~6.11 旧内核节点上自动无感回退至标准 `/dev/fuse` 多线程并发读取）。
   * **VFS 自适应缓存协同**：默认开启 `FUSE_CAP_READDIRPLUS`、`Negative Dentry Cache`（使 Python `import` 等海量不存在路径探测提速 3\~5 倍）与 `FUSE_CAP_PARALLEL_DIROPS`；对 `ReadWriteOnce (RWO)` 单机独占 PVC 与标记了 `user.arc.pin="1"` 的只读目录，自动将内核 `entry_timeout / attr_timeout` 从 RWX 常规的 `1~3s` 动态放大至 **`60~300s`**（配合 `FUSE_CAP_AUTO_INVAL_DATA`），使多 Epoch 训练的重复元数据查询 100% 在内核 Dcache 纳秒级命中。
5. **双路 NUMA 亲和与 Per-CPU 微批令牌预领（消除多核伪共享）**：
   * 针对 64\~128 核双路 GPU 服务器，各 Worker 线程在 Thread-Local 维护配额与 QoS 令牌微批余额——每次从所属 PVC 的共享原子桶一次性批领 `64 个 Meta Token` 或 `16 MiB 数据额度` 在核内无锁扣减（耗尽或每 `50ms` 归还同步），彻底消除多核高频争抢同一 `AtomicI64` 引发的跨 Socket 缓存一致性风暴（Cacheline Bouncing）。
6. **单进程内“热路径 vs S3 冷路径”舱壁隔离（Bulkhead Isolation）**：
   * 为防止单进程复用架构下后端对象存储（S3）突发抖动、超时或返回 `503 SlowDown` 时牵连同节点其他 PVC，`arcio-node` 将**本地全闪 VFS 工作池**与**远端 S3 网络 I/O 池**严格物理隔离，并对每个 PVC 施加独立的并发 S3 回源信号量上限与快速超时熔断——即使后端 S3 彻底断连，本机所有 PVC 的全闪热数据读写依然 **100% 满速无感运行**。
