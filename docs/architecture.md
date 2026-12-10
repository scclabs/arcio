# ArcIO 总体架构与混闪核心引擎设计

本文档详细阐述 **ArcIO** 的底层设计哲学、物理存储布局、无数据库薄存根（Thin-HSM）机制、双态对象下沉格式（同目录 `.tar` 小文件聚合与存量 S3 `1:1` 原样直通）、冷读流式内存预取管线，以及彻底取代外部数据库与 `etcd` 的无锁共享槽位协同协议。

---

## 1. 设计背景与核心原则

### 1.1 为什么不采用“胖客户端 + 外部通用分布式 KV”架构？
以开源云原生文件系统（如社区版 JuiceFS + TiKV）为代表的传统存算分离方案在多租户企业级场景下存在三大结构性瓶颈：
1. **跨网分布式事务延迟高**：客户端每次执行 `create` / `unlink` / `rename` 均需经历授时器（TSO）取时间戳与两阶段提交（Percolator 2PC）多轮网络 RTT，高并发争抢目录时乐观锁重试风暴严重。
2. **通用 LSM-Tree 缺乏多租户硬隔离**：所有租户共享底层 RocksDB 实例与 Compaction 带宽，单一租户执行大规模 `rm -rf` 产生的海量 MVCC 墓碑（Tombstone）会直接拖垮全集群其他租户的 P99 元数据延迟。
3. **重复造轮子且放弃了现有全闪原生能力**：当数据中心**已经拥有高性能全闪共享文件系统**（GPFS / VastData / CephFS / 高端全闪 NAS）时，自建一套外部分布式元数据数据库不仅研发运维极重，还在热数据路径上引入了多余的序列化与 FUSE 拷贝损耗。

### 1.2 ArcIO 的四大第一性设计公理
1. **必选全闪做核心、可选 S3 做弹性卸载**：底层全闪共享文件系统（`/mnt/flash`）本身就是百亿级强一致分布式元数据引擎与高速热数据池；10 亿个被掏空数据块的空壳 Inode 仅占用约 `1~2 TiB` 全闪空间。对象存储（S3）作为纯可选插件按需接入，未接入时系统即是一套完整的全闪统一多协议网关。
2. **热路径内核态零拷贝直通**：通过改造 `libfuse3 passthrough_hp` 高性能骨架并启用 Linux **`FUSE Passthrough`**（及 `READDIRPLUS` 内核属性缓存），未设带宽上限的热文件在 `open()` 后直接由内核读写底层全闪句柄，跑出 **98%+ 原生全闪吞吐**。
3. **消灭后台碎片 GC（目录局部性未压缩 `.tar` 聚合）**：利用真实业务“同一父目录下小文件同生共死”的生命周期局部性，按父目录边界将冷小文件聚合为标准未压缩 `64MiB .tar` 对象上传 S3；整目录删除时直接整包 `DeleteObject`，彻底省去重型后台碎片搬运（Compaction），且灾难恢复可直接用标准 `tar -xf` 无损解包。
4. **单二进制零外部组件（Zero-DB / Zero-etcd）**：所有网关/宿主机节点均为对等无状态进程（`arcd`），集群策略分发与跨节点配额/监控汇聚完全通过 `/mnt/flash/.arc_ctrl/` 下的原子配置文件与每节点独立 32KB 无锁槽位文件完成。

---

## 2. 底层全闪共享文件系统物理目录布局

ArcIO 仅要求底层全闪存储提供标准 POSIX 共享目录 `/mnt/flash`（对支持 `user.*` 扩展属性的全闪直接使用 `xattr`；对极少数不支持 `xattr` 的老旧挂载自动回退至 64 字节固定魔数存根文件头）：

```text
/mnt/flash/
├── .arc_ctrl/                              # 全局控制与无锁协同区（仅宿主机/网关 arcd 可见，对租户完全隐藏）
│   ├── cluster.json                        # 集群全局配置（含可选后端 S3 连接池、KMS 端点、默认冷化阈值）
│   ├── policies.json                       # 租户列表、目录级 Quota/QoS/ILM/定时快照/克隆策略表（带单调递增 version）
│   ├── scheduler.lease                     # 去中心化定时快照与后台维护非阻塞抢占锁
│   ├── iam/<tenant_id>.json                # 租户内 S3 多子账号、Prefix 策略与 POSIX UID 映射表（秒级热加载）
│   ├── jobs/warmup_<job_id>.json           # 跨节点无锁哈希分片并发预热任务单
│   ├── wal/tier_<node_id>.wal              # 节点专属 S3 打包下沉轻量预写日志（防崩溃残留孤儿 S3 对象）
│   ├── audit/<YYYY-MM-DD>/node_<id>.zst    # 哈希链防篡改异步合规审计日志（封卷后高优下沉 S3）
│   ├── journal/<policy_id>/epoch_<E>_*.jnl # 受灾备保护目录的世代变更追加日志（实现零扫盘跨集群异步 DR）
│   └── stats/                              # 每节点独占写入的无锁二进制统计槽（零锁竞争）
│       ├── baseline.slot                   # 在线零停机配额对账（reconcile）校准基线槽
│       ├── node_gw01.slot                  # gw01 专属 32KB~64KB 槽位（每秒原子刷新）
│       └── node_gw02.slot                  # gw02 专属槽位
│
└── tenants/                                # 多租户物理隔离根区
    └── <tenant_id>/                        # 绑定 RESOLVE_IN_ROOT 防逃逸 + MOUNT_ATTR_IDMAP (BaseUID = TenantID * 1000000)
        ├── fs/                             # 文件系统主命名空间（同时可作为统一 S3 桶视图导出）
        │   ├── <业务目录与文件...>           # 热文件保留完整数据块；冷文件 ftruncate(0) 留空壳 Inode + user.arc.tier
        │   ├── .arc_trash/                 # 文件系统防误删回收站（按 YYYY-MM-DD/原路径 组织，高优下沉 S3）
        │   └── .arc_snap_store/            # O(1) 快照写前懒保存历史版本仓（按 <policy_dir>/<epoch>/ 组织，高优下沉 S3）
        │
        ├── block/                          # 块存储承载区（对接 SPDK nvmf_tgt bdev_uring）
        │   ├── active/<vol_id>.lvs         # 活跃 NVMe 逻辑卷池/稀疏镜像文件（100% 常驻全闪保障微秒延迟）
        │   ├── esnap/<snap_id>.img         # 冻结只读外部快照镜像（支持按 4MiB 稀疏块下沉 S3 + PUNCH_HOLE）
        │   └── .arc_trash/<vol_id>.meta    # 已软删除解绑 NQN 的待回收块卷
        │
        └── s3/                             # 独立对象存储桶区（不与 NFS 混用的纯 S3 Bucket 存放于此）
            └── <bucket_name>/
                ├── <object_key...>
                └── .arc_s3_trash/          # S3 DELETE 软删除回收站
```

---

## 3. 薄存根（Thin-HSM）与双态 S3 数据布局

当接入可选后端混闪 S3 对象存储后，`arcd` 在同一套存根机制上同时支持 **“类 WekaFS 小文件聚合成大对象”** 与 **“存量 S3 对象 1:1 原样透明访问”** 两种形态。

### 3.1 Inode 扩展属性（`xattr`）契约

每个位于 `fs/` 或 `s3/` 下的文件通过轻量扩展属性描述其分层与快照状态（总大小 `< 160 Bytes`，现代全闪如 GPFS / CephFS / XFS 均直接内联在 Inode 内部，读取 `0` 额外磁盘寻道）：

| 属性键名 | 示例值 | 语义说明 |
| :--- | :--- | :--- |
| `user.arc.policy` | `P_1024` | 仅打在设置了 Quota/QoS/监控的**策略锚点目录**上，子孙项在内存自动继承 |
| `user.arc.epoch` | `6` | 文件或目录最后一次发生内容变更时的快照世代号，用于 `O(1)` 快照懒分裂判定 |
| `user.arc.tier` | `pack://t1/202612/p_9f8a.tar?off=512&len=14200&sz=14200&csum=9a8f12c4`<br/>或 `raw://lake-bkt/train/part-01.parquet?sz=134217728&etag="a1b2"` | 存在此属性且物理块为 0 表示文件处于 **COLD（冷存根态）**；`getattr` 直接返回 `sz` 作为 `st_size`，并内嵌 `XXH3/CRC32C` 端到端完整性摘要 |
| `user.arc.pin` | `flash` 或 `until=1735689600` | **热数据钉住**（免疫高水位冷化淘汰）或 `evict_now`（标记立即异步释空下沉） |
| `user.arc.clone_src` | `P_1024:5` | 标记基于源策略目录特定历史世代（`epoch=5`）创建的**零拷贝可写克隆分支** |
| `user.arc.worm` | `mode=comp,until=1798761600` | 目录/文件级 **WORM 防篡改合规锁**（对应 S3 Object Lock `Governance/Compliance`） |
| `user.arc.vstat` / `vquota` / `vcmd` | 虚拟只读/受控属性 | 容器/NFS 内租户免特权自助查询文件冷热层级、目录三元配额余量及触发受控预热 |

### 3.2 形态一：同目录标准未压缩 `.tar` 聚合（海量小文件与通用冷数据）

```mermaid
sequenceDiagram
    participant W as Tiering Worker (后台冷化协程)
    participant F as /mnt/flash (全闪共享盘)
    participant S3 as 混闪 S3 对象存储

    W->>F: 1. 扫描冷目录 (atime > 阈值，或 .arc_trash / .arc_snap_store)
    W->>F: 2. 将同一父目录下多个冷小文件 (<16MiB) 流式拼装为 64MiB 标准未压缩 .tar
    Note over W,S3: 每个小文件在 .tar 内天然按 512B 扇区对齐，记录精确数据区 {off, len}
    W->>S3: 3. PUT s3://arc-pool/<tenant>/packs/<dir_hash>_<uuid>.tar
    W->>F: 4. 校验 mtime 未变后，写入 user.arc.tier="pack://..." 并调用 ftruncate(fd, 0)
    Note over F: 瞬间释放 100% 全闪物理块，仅留空壳 Inode；若期间文件被改写则自动放弃本次掏空
```

* **单文件精准直读**：由于采用未压缩 POSIX `.tar` 格式，文件原始字节连续存放在 `[off, off + len)` 区间，客户端仅需一次标准 HTTP `Range: bytes=off-(off+len-1)` 即可零解压拿到原始数据。
* **大文件分片下沉**：对于 `>= 64MiB` 的冷大文件，直接作为多段标准对象（或按 `64MiB` Part 切片）上传 S3，支持大文件任意区间按需流式读取。
* **零后台碎片 Compaction**：同一父目录下的小文件被打包在同一组 `.tar` 中；当业务执行 `rm -rf <old_dir>` 或快照/回收站过期清理时，包内有效文件数直接归零，后台异步执行单条 S3 `DeleteObject` 即可整包释放空间，完全规避了跨目录混装导致的读回重打包写放大。

### 3.3 形态二：外部存量 S3 对象 `1:1` 原样直通映射

针对数据湖中已有的数百 TB 存量 S3 Bucket（或要求底层 S3 桶物理对象保持 1:1 原名供外部第三方引擎直连的目录）：
1. **秒级元数据挂载（Lazy / Batch Stubbing）**：通过 `arcctl tier import-s3 s3://lake-bkt/prefix /tenantA/lake`（或目录首次 `readdir` 懒加载），在 `/mnt/flash` 对应路径快速生成 `0` 字节空壳文件并写入 `user.arc.tier="raw://lake-bkt/key?sz=..."`，**零数据搬运即可在 NFS / POSIX 侧看到完整目录树**。
2. **读写闭环**：只读访问走流式 Range 读取；若在 POSIX 侧对该原样映射目录下的文件发生改写或新建，数据先高速写入全闪文件，`close()` 后由后台 Flusher 以 **1:1 标准 Multipart Upload 原名回刷**至目标 S3 Bucket。

### 3.4 主动数据编排（并发预热 / Pinning / ILM）与 `64KiB` 分帧加密巡检

除被动冷却外，`arcd` 提供面向 AI 训练与企业安全合规的主动分层治理（完整工程方案见 [extended-features-plan.md](extended-features-plan.md)）：
1. **无协调器跨节点分片并发预热（`arcctl tier warmup`）**：所有在线 `arcd` 节点根据 `stats/node_*.slot` 活跃心跳自动计算节点序号，按 `xxh3(dir_inode) % N` 无锁分片并发将冷数据集水合回全闪（或计算节点内存预取池），多机带宽线性叠加且零重复 S3 拉取。
2. **热钉住与规则化 ILM**：支持通过 `user.arc.pin` 或 `policies.json` 中的 `ilm_rules` 将 `< 16KiB` 索引小文件与核心底座权重永久钉在全闪层，对训练中间 Checkpoint 设置短周期（如 `6h`）快速下沉，并完整保留 POSIX/NFSv4 ACL 于 `.tar` PAX 扩展头中。
3. **支持 Range 直读的 `64KiB` 分帧信封加密与端到端校验**：对接外部 KMS（Vault/KMIP）实现每租户独立密钥下沉加密；对象内部按 **`64KiB` 独立 `AES-256-GCM` AEAD 帧**切分（空间膨胀仅 `0.024%`），完美保留 `.tar` 内小文件单次 HTTP `Range GET` 随机直读与流式解密（单核 `> 8 GiB/s`），同时通过流水线 `XXH3-64 / CRC32C` 校验拦截静默比特翻转。

---

## 4. 数据读写快慢路径优化（消除冷读全闪写放大与内存整包预取）

基于 `libfuse3 passthrough_hp` 改造的 `arcd` 文件引擎将读写严格拆分为三条最优路径：

### 4.1 热文件直通路径（Hot Path）
* 当 `open()` 目标文件无 `user.arc.tier` 属性（即 **HOT 态**），且所属策略目录未触发 Data QoS 限流上限时：
  * `arcd` 立即调用内核 `ioctl(fuse_fd, FUSE_DEV_IOC_BACKING_OPEN, &map)` 激活 **`FUSE Passthrough`**；
  * 后续所有 `read()` / `write()` / `mmap()` 在 Linux 内核 VFS 层直接转发至底层 `/mnt/flash` 内核客户端，**0 用户态内存拷贝、0 上下文切换**。
* 目录遍历统一启用 **`FUSE_CAP_READDIRPLUS`** 与内核 `entry/attr_timeout` 缓存，单次 `ls -l` 批量返回目录项与真实 `st_size`，消除 90% 元数据陷入开销。

### 4.2 冷文件流式直返与节点内存整包预取（Cold Read Path —— 0 锁 / 0 全闪刷盘）
传统 HSM 在读取冷存根时“加锁将整文件拉回全闪盘再读取”，会造成严重的**首字节卡顿、全闪写放大与冷扫描缓存污染**。ArcIO 采用 **“只读不回刷全闪 + 同目录 `.tar` 节点内存预取”**：
1. **大文件 / 存量原样对象冷读**：`arcd` 按应用请求的 `(offset, size)`（对齐至 `4MiB` 预读窗口）直接向混闪 S3 发起 `Range GET`，数据流式直返应用缓冲区，**不写回全闪共享盘、不加跨机 `flock` 锁**，首字节延迟仅 `2~5ms`。
2. **小文件冷目录“反超全闪”自适应内存预取（带顺序度检测器）**：
   * 每个网关/宿主机 `arcd` 在本机内存维护一个定长弹性环形 **Pack LRU 缓存池**（默认上限 `1~4 GiB`，空闲自动释放）。
   * **防随机读放大（Sequential Detector）**：对某父目录下的前 `1~2` 次孤立冷小文件读取，仅发送精准字节区间 `Range: bytes=off-(off+len-1)`（`0` 带宽浪费）；一旦检测到短时间窗口内同一目录命中 `>= 3` 个冷小文件（判定为 AI DataLoader / 批处理遍历），立即异步用 **1 次 GET** 拉取整个 `64MiB .tar` 包驻留本机内存。
   * 同目录下紧随其后的**数千个相邻小文件读取，100% 在本机内存按偏移切片以 `0.01ms` 直接返回**——零 S3 请求、甚至无需跨网访问底层全闪存储！

### 4.3 冷文件写时转热（Copy-on-Write Hydration）
* **仅当冷存根文件被以写模式打开（`O_WRONLY` / `O_RDWR` / `truncate`）时**：
  * 若为 `O_TRUNC` 覆写：直接删除 `user.arc.tier` 属性，转为空白全闪热文件直写（0 网络拉取）！
  * 若为局部随机改写：`arcd` 对底层空壳文件加跨节点 POSIX `flock` 排他锁，将原数据完整拉回填充至 `/mnt/flash` 对应文件、清除 `user.arc.tier` 转为 **HOT 态**，随后交由热路径全速读写。

---

## 5. 无锁共享槽位协同协议（彻底砍掉外部 DB 与 `etcd`）

为了在多网关/多宿主机节点间同步策略配置、统计全局目录级 Quota 水位并汇聚全集群监控指标，ArcIO 利用底层必选的共享全闪文件系统实现**无锁分槽位账本（Per-Node Lock-Free Stat Slots）**：

### 5.1 策略秒级热分发
管理员执行 `arcctl quota/qos/tenant ...` 时，CLI 通过 `flock(".arc_ctrl/policies.lock")` 将新策略写入临时文件并原子 `rename` 覆盖 `/mnt/flash/.arc_ctrl/policies.json`（版本号递增）。所有 `arcd` 节点每秒仅执行一次轻量 `stat()` 检查 `mtime`，发现变更即热加载更新内存策略树。

### 5.2 每节点 32KB 二进制统计槽结构（`node_<id>.slot`）
集群内每台 `arcd` 节点**仅打开并顺序覆写自己专属的 `stats/node_<id>.slot` 文件**（跨节点 0 写冲突、0 锁等待）：

```c
// node_<id>.slot 紧凑二进制布局（支持 mmap / 单次 pwrite 原子刷盘）
struct NodeStatSlotHeader {
    uint32_t magic;           // 0x41524353 ("ARCS")
    uint32_t version;         // 协议版本 = 1
    uint64_t seq_no;          // 奇数表示写入中，偶数表示写入完成（SeqLock 无锁读校验）
    uint64_t timestamp_ms;    // 节点心跳时间戳（超过 5s 未更新判定节点离线告警）
    uint32_t entry_count;     // 策略锚点（租户/目录/卷/桶）条目数
};

struct PolicyStatDelta {
    uint64_t policy_id;       // 租户或受控目录/块卷/桶的唯一 64 位 ID
    int64_t  logical_bytes;   // 本节点累计逻辑容量净增减量（或定期校准基线偏移）
    int64_t  flash_bytes;     // 本节点累计全闪物理容量净增减量
    int64_t  pinned_bytes;    // 本节点累计钉住在全闪层的不可淘汰容量净增减量
    int64_t  s3_bytes;        // 本节点累计下沉 S3 容量净增减量
    int64_t  inode_count;     // 本节点累计文件数净增减量
    uint64_t meta_ops;        // 累计元数据操作次数
    uint64_t read_bytes;      // 累计读流量
    uint64_t write_bytes;     // 累计写流量
    uint64_t throttle_us;     // 累计触发 QoS 限流等待微秒数
};
```

* **0.5 毫秒全局汇总**：即使集群规模达 100 台网关/宿主机、纳管 500 个受控目录，每个槽位文件仅 `32 KiB`，总读取量仅 `3.2 MiB`。任意 `arcd` 节点后台每秒并发读取所有槽位（通过 `seq_no` 奇偶校验实现无锁一致性读取），在内存相加即获得**全集群每个租户、每个策略目录的实时精确用量与聚合吞吐**。

---

## 6. 极致性能优化与极致资源消耗控制

为了支持将 `arcd` 直接下沉部署在海量计算节点宿主机（或 DPU ARM 核）上而**不抢占业务 GPU/CPU 与内存资源**，系统在热路径延迟与自身资源占用上实施了全栈极限压榨（设计目标：**单宿主机基线常驻内存 `< 48 MiB`，空闲 CPU `≈ 0.0%`**）：

### 6.1 极致性能压榨（Extreme Performance）

| 优化维度 | 具体工程机制 | 性能收益 |
| :--- | :--- | :--- |
| **跳过本地网络协议栈** | K8s CSI 文件卷直接采用宿主机 VFS Bind-Mount（跳过 NFS/SunRPC 回环）；本机块卷采用 Linux `ublk`（跳过 TCP/NVMe 封装） | 小文件与高并发随机 IOPS 提升 **2~3 倍**，CPU 软中断降低 70% |
| **元数据负缓存与并行目录锁** | 开启 FUSE `Negative Dentry Cache`（缓存 `ENOENT` 查找结果）、`FUSE_CAP_PARALLEL_DIROPS`（同目录并发创建/查找不串行加锁）及 `FUSE_CAP_AUTO_INVAL_DATA` | Python `import`（数十万次不存在路径探测）与高并发训练启动提速 **3~8 倍** |
| **`io_uring` 批处理与注册页** | 在 QoS 限流转发与 `ublk` / `SPDK bdev_uring` 路径启用 `IORING_SETUP_COOP_TASKRUN`（消除跨核 IPI 中断风暴）与 `Registered Fixed Buffers` | 每次 I/O 减少页表钉住（Pin/Unpin）与系统调用开销，P99 尾延迟下降 40%+ |
| **元数据与 S3 连接热复用** | 底层全闪句柄采用分片无锁句柄池复用；S3 客户端采用 HTTP/2 多路复用连接池 + DNS 本地缓存 + 预签名计算缓存 | 消除冷读首包 TLS 握手开销，冷文件流式首字节稳定在 `2~5ms` |

### 6.2 极致资源节流（Extreme Resource Efficiency）

1. **单宿主机“单进程多挂载点多路复用”（Single-Process Multi-Mount Multiplexing）**：
   * 即使一台 K8s 宿主机上同时运行了 60 个分属不同租户的 Pod，宿主机上**永远只运行唯一一个 `arcd` 进程**。
   * 通过单一 Tokio / `io_uring` 异步工作线程池同时服务多个 `/dev/fuse` Session FD 与 `ublk` 队列，避免“每 PVC 一个 FUSE 进程”导致的数 GB 内存浪费与线程上下文切换灾难。
2. **消灭双份页缓存（Zero Double Page-Caching）**：
   * 传统 FUSE 文件系统最大的内存黑洞是“底层文件系统一份 Page Cache + FUSE 上层又缓存一份 Page Cache”。
   * ArcIO 在热路径启用 `FUSE Passthrough` 后，读写直接映射到底层 `/mnt/flash` 单一内核 Page Cache；在 QoS 限流路径采用 `FOPEN_DIRECT_IO` / 内核 Pipe `splice` 直传，**杜绝双倍宿主机内存消耗**。
3. **弹性自归还预取内存池（`MADV_FREE` Elastic Buffer Pool）**：
   * 冷小文件 `64MiB .tar` 内存预取池采用 `mmap(MAP_ANONYMOUS)` 块管理；当某个预取块超过 30 秒未被访问或宿主机 `MemAvailable` 低于安全水位时，立即调用 `madvise(addr, len, MADV_DONTNEED)` **将物理页即时归还操作系统内核**，空闲态预取池物理内存占用归零。
4. **紧凑 Arena 内存布局与有界 FD 淘汰（Bounded Arena Table）**：
   * `arcd` 用户态**不缓存全量目录树**（交由内核 VFS Dcache 按内存压力自动回收），仅维护当前打开文件的紧凑 `InodeState`（压缩至 **`64 Bytes`/条目**，采用预分配 Slab Arena 消除 `malloc` 碎片：即使并发打开 10 万文件也仅占 **`6.4 MiB`** 内存），并对底层全闪打开的 FD 设软上限（如 `16,384`）按 Clock-LRU 自动回收。
5. **零空转烧核（Event-Driven Zero-Idle CPU）**：
   * K8s 计算节点块设备采用事件驱动的 Linux `ublk`；独立/混部网关上的 `SPDK nvmf_tgt` 开启 **Dynamic Interrupt Mode（动态中断/轮询自适应切换）**——无流量时线程进入 `epoll` 休眠（CPU `≈ 0%`），高负载到来微秒级自动唤醒轮询模式，彻底告别 DPDK 空跑占满整颗物理核的资源浪费。

### 6.3 生产级无损热升级与崩溃一致性自愈

针对单宿主机单 `arcd` 多挂载点复用架构，系统内置零中断升级与断电自愈机制（详见 [extended-features-plan.md](extended-features-plan.md)）：
* **FUSE 会话句柄无缝交接（`< 30ms` 无感热升级）**：热升级时旧 `arcd` 暂停读取 `/dev/fuse`（新请求暂存内核 `fuse_iqueue`，已激活的 `FUSE Passthrough` 内核直通读写完全不断流），排空用户态在途协程后通过 `SCM_RIGHTS` / `systemd FDSTORE` 将所有 `/dev/fuse` 句柄与紧凑 `memfd` Inode 映射表移交新进程直接续接，运行中容器 `0` 报错。
* **`ublk` 崩溃自愈与 WAL-lite 对账**：默认启用 Linux 6.1+ `UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE`，即便进程意外崩溃重启也可自动恢复挂起块请求；配合每节点专属 `.arc_ctrl/wal/tier_<node>.wal` 回收未提交孤儿 S3 聚合包，以及 `arcctl quota reconcile` 在线无阻塞更新 `baseline.slot` 校准配额。
