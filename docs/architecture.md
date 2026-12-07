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
│   ├── cluster.json                        # 集群全局配置（含可选后端 S3 连接池、默认冷化阈值）
│   ├── policies.json                       # 租户列表、目录级 Quota/QoS/监控锚点策略表（带单调递增 version）
│   └── stats/                              # 每节点独占写入的无锁二进制统计槽（零锁竞争）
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
| `user.arc.tier` | `pack://t1/202612/p_9f8a.tar?off=512&len=14200&sz=14200&mtime=1733560000`<br/>或 `raw://lake-bkt/train/part-01.parquet?sz=134217728&etag="a1b2"` | 存在此属性且物理块为 0 表示文件处于 **COLD（冷存根态）**；`getattr` 直接返回 `sz` 作为 `st_size`，使得 `ls -lh` 与应用 `stat()` 看到 100% 真实文件大小 |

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
2. **小文件冷目录“反超全闪”内存预取**：
   * 每个网关/宿主机 `arcd` 在本机内存（或 `/dev/shm`）维护一个定长环形 **Pack LRU 缓存池**（如 `2~8 GiB`）。
   * 当 AI DataLoader 顺序读取某冷目录下第 1 个小文件时，`arcd` 识别其属于 `p_9f8a.tar`（`64MiB`），在返回当前小文件的同时**单次并发 GET 拉取整个 `64MiB .tar` 包驻留本机内存**。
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
    int64_t  s3_bytes;        // 本节点累计下沉 S3 容量净增减量
    int64_t  inode_count;     // 本节点累计文件数净增减量
    uint64_t meta_ops;        // 累计元数据操作次数
    uint64_t read_bytes;      // 累计读流量
    uint64_t write_bytes;     // 累计写流量
    uint64_t throttle_us;     // 累计触发 QoS 限流等待微秒数
};
```

* **0.5 毫秒全局汇总**：即使集群规模达 100 台网关/宿主机、纳管 500 个受控目录，每个槽位文件仅 `32 KiB`，总读取量仅 `3.2 MiB`。任意 `arcd` 节点后台每秒并发读取所有槽位（通过 `seq_no` 奇偶校验实现无锁一致性读取），在内存相加即获得**全集群每个租户、每个策略目录的实时精确用量与聚合吞吐**。
