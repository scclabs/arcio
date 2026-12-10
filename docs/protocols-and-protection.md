# 多协议服务（NFS / NVMe-oF / S3）与数据保护（快照 + 回收站）设计

本文档详细定义 **ArcIO** 如何基于同一套全闪（+可选 S3）底座，对外交付兼容 **TCP 与 RDMA** 的文件、块、对象三大存储协议，以及各协议下的 **快照（Snapshot）** 与 **回收站（Recycle Bin / Trash）** 极简高性能实现机制。

---

## 1. 文件存储协议：NFS v3 & NFS v4.2（TCP & NFSoRDMA）

### 1.1 内核态 `knfsd` + `arcd` 融合导出架构
ArcIO 不在用户态重新编写易出兼容性问题的 NFS 协议状态机，而是直接复用久经考验的 **Linux 内核原生 `knfsd`（支持 NFSv3、NFSv4.2 及 `svcrdma` NFSoRDMA）**：

1. **挂载与导出链路**：
   * 网关节点上，`arcd` 将底层 `/mnt/flash/tenants/<tenant_id>/fs` 挂载于宿主机受控路径 `/var/lib/arcio/exports/<tenant_id>`，并开启 **`FUSE_CAP_EXPORT_SUPPORT`**（支持 NFS File Handle 跨网关编码寻址与重连恢复）与 **`MOUNT_ATTR_IDMAP`**。
   * Linux `knfsd` 针对每个租户配置独立导出项（绑定租户专属 VIP / VLAN / CIDR 或 Kerberos 域，开启 `rw,async,no_root_squash,no_subtree_check,fsid=<tenant_uuid>`）。
   * 监听端口同时开启 TCP `2049` 与 RDMA `20049`（`echo "rdma 20049" > /proc/fs/nfsd/portlist`）。
2. **数据面零拷贝优势**：
   * 热文件读写时，`knfsd` 的内核 RDMA/Socket 页缓冲区通过 `FUSE Passthrough` 在内核空间直接读写底层全闪客户端 Page Cache，支持 NFSv4.2 **Server-Side Copy（`copy_file_range`）** 与稀疏打洞（`ALLOCATE / DEALLOCATE`）。
   * 完整透传标准 **POSIX ACL（`system.posix_acl_*`）与 NFSv4 ACL（`system.nfs4_acl`）**，并在冷数据打包为 `64MiB .tar` 时无损编码进 POSIX.1-2001 PAX 扩展头。
   * 多台网关对同一 `/mnt/flash` 组成 **Active-Active L3/ECMP 或 VIP 漂移高可用集群**，单网关下线客户端无感重连。

### 1.2 文件系统回收站（`.arc_trash` —— `O(1)` 原子重命名）
* **拦截机制**：当客户端通过 NFSv3/v4.2 执行 `REMOVE`（`unlink`）或 `RMDIR` 时（目标路径不在 `.arc_trash` 内）：
  1. `arcd` 自动在 `/mnt/flash/tenants/<tenant>/fs/.arc_trash/<YYYY-MM-DD>/<原相对父目录>/` 下确保目录存在；
  2. 执行同文件系统内的 **`rename(src_path, trash_path.<timestamp_hex>)`**（耗时 `< 0.05ms`，无论 100GB 热文件还是已下沉 S3 的 `0` 字节空壳存根均 **0 数据搬运**）。
* **空间治理与可选 S3 联动**：
  * 移入 `.arc_trash` 的文件是否计入租户逻辑配额可按策略配置（默认计入总逻辑配额，防止恶意利用回收站无限占空间）。
  * **高优冷化卸载**：一旦系统接入了可选后端 S3，后台 `Tiering Worker` 会将 `.arc_trash` 设为**最高优先级冷化队列**（无需等待常规 14 天冷却期，如移入回收站满 10 分钟即自动打包为 `.tar` 上传 S3 并 `ftruncate(0)` 清空全闪物理块），实现**几乎不消耗全闪容量的长周期回收站**。
* **自助恢复与自动清理**：
  * 租户 `root` 可在挂载根目录看到虚拟目录 `.trash/`，直接通过标准 `mv .trash/2026-12-07/proj/a.pt ./proj/a.pt`（或 `arcctl trash restore`）原位秒级恢复。
  * 后台 Reaper 线程按租户保留策略（如 `retention_days = 7`）定期物理清理过期回收站条目并释放对应 S3 聚合包引用。

### 1.3 文件系统快照（`O(1)` 世代号 + 写前懒保存 `.arc_snap_store`）
为了在**任意第三方 POSIX 全闪（即使无原生子目录快照 API 或不支持 `FICLONE`）**且包含**十亿级冷热混合小文件**的场景下实现毫秒级打快照，ArcIO 采用 **Epoch 世代号写前懒保存状态机**：

```mermaid
stateDiagram-v2
    [*] --> Live_Epoch5: 目录当前世代 dir_epoch = 5
    Live_Epoch5 --> Live_Epoch6: 执行 arcctl snap create (仅原子递增 dir_epoch=6，耗时 0.1ms)

    state Live_Epoch6 {
        [*] --> CheckFileEpoch: 收到针对文件 F 的操作
        CheckFileEpoch --> DirectRead: 只读访问 (open O_RDONLY) -> 0 开销直读原文件
        CheckFileEpoch --> FastWrite: 写/删新文件 (F.epoch == 6) -> 直接修改/移入回收站
        CheckFileEpoch --> PreserveMove: unlink 或 rename 覆盖旧文件 (F.epoch <= 5) -> O(1) rename 旧文件至 .arc_snap_store/5/
        CheckFileEpoch --> PreserveCopy: 原地改写旧文件 (F.epoch <= 5, O_RDWR/truncate) -> copy_file_range 备份旧版至 .arc_snap_store/5/ 后置 F.epoch=6
    }
```

* **快照只读浏览（`.snap/<snap_name>/`）**：
  * 当用户读取 `<policy_dir>/.snap/snap_5/sub/foo.bin`（对应世代 `E = 5`）时：
  * `arcd` 按世代号从小到大检索 `.arc_snap_store/{5..current_epoch}/sub/foo.bin` 中**最早被保存的历史副本**；若未找到历史副本且当前实时目录中的 `foo.bin` 创建世代 `created_epoch <= 5`，则直接映射读取当前实时文件。
* **可选 S3 降本增益**：所有进入 `.arc_snap_store/<epoch>/` 的历史副本均为 **100% 只读不可变文件**，接入后端 S3 后立即由后台 Packer 自动聚合下沉至 S3 并释放全闪块。

### 1.4 定时快照、目录级零拷贝可写克隆、WORM 防勒索与异地异步灾备
基于上述 `Epoch` 世代状态机，进一步交付四项企业级高级数据保护能力（完整工程细则参见 [extended-features-plan.md](extended-features-plan.md)）：
1. **去中心化定时快照调度**：集群存活节点每分钟非阻塞抢占 `.arc_ctrl/scheduler.lease` 执行周期性（Hourly/Daily/Weekly）`O(1)` 快照递增与过期世代清理，零外部 Cron/etcd 依赖。
2. **十亿文件毫秒级零拷贝可写克隆（Writable Directory Clone）**：通过 `user.arc.clone_src = "<src_policy>:<epoch>"` 将新分支目录指向源快照世代；未修改文件零拷贝共享直读源热块或冷 S3 `.tar` 区间，改写或删除时按需在分支本地执行 CoW 分裂或写入 Whiteout 墓碑。
3. **目录级 WORM 合规锁与防勒索快照熔断**：通过 `user.arc.worm = "mode=<gov|comp>,until=<ts>"`（结合集群槽位中位数时钟防单机改时）硬拦截保留期内的任何删改操作；当槽位计数器检测到目录 `unlink/rename` 速率突增 `> 10x` 基线且伴随勒索后缀特征时，1 毫秒内自动触发带 `immutable` 锁的紧急 `O(1)` 快照。
4. **Epoch-Journal 零扫盘跨集群异步灾备**：对受灾备保护的目录按节点追加轻量变更路径日志（`epoch_{E}_node_{id}.jnl`），到达 RPO 周期时封存世代并在内存折叠去重，仅增量同步存活变更文件与 `.tar` 包，彻底告别十亿文件全盘 `rsync` 扫描。

---

## 2. 块存储协议：NVMe/TCP & NVMe/RDMA（基于 SPDK）

块存储服务直接集成高性能用户态存储框架 **Intel SPDK (`nvmf_tgt`)**，将块设备映射为 `/mnt/flash/tenants/<tenant>/block/` 下的文件载体，兼具微秒级 RDMA 性能与零造轮子的成熟度。

### 2.1 I/O 栈与多网关 ANA 多路径高可用
```text
NVMe Initiator (Linux nvme-tcp / nvme-rdma + Native NVMe Multipath)
        │  (Active/Optimized Path)          │  (Standby/Non-Optimized Path)
        ▼                                   ▼
[ Gateway-01: SPDK nvmf_tgt ]       [ Gateway-02: SPDK nvmf_tgt ]
        │  bdev_set_qos_rate_limits (卷级 QoS)
        │  bdev_lvol / esnap (CoW 快照与薄配置)
        │  bdev_uring (Linux io_uring 异步直通)
        ▼                                   ▼
      /mnt/flash/tenants/<tenant>/block/active/<vol_id>.lvs  (共享全闪底座)
```

* **多路径故障秒级切换**：每创建一个块卷，`arcctl` 为其分配主网关（ANA 状态设为 `Optimized`）与备网关（ANA 状态设为 `Inaccessible/Standby`，未持有文件写锁）。主网关心跳超时（通过 `.arc_ctrl/stats/node_*.slot` 检测）后，备网关在 `< 1s` 内抢占底层全闪卷文件的 POSIX 排他租约锁，加载 `lvstore` 并将 ANA 状态切换为 `Optimized`，客户端内核 NVMe Multipath 自动无感切流。
* **多租户安全隔离**：每个租户分配独立 NVMe-oF Subsystem NQN（`nqn.2026-12.io.arcio:<tenant>:<vol>`），支持 **Host NQN 白名单 + NVMe 2.0 标准 `DH-HMAC-CHAP` 双向鉴权**，严防租户间误挂载或嗅探。
* **本机免网络直通与零烧核节能**：在 K8s 宿主机挂载本机块 PVC 时，自动切换为 Linux 内核 **`ublk`（`io_uring` 事件驱动块设备）** 直挂进容器，跳过 TCP/NVMe 网络封装且空闲 CPU `0.0%`；在网关模式下启用 **SPDK Dynamic Interrupt Mode（自适应中断/轮询切换）**，无流量时自动休眠释放物理核。

### 2.2 块存储 QoS、快照与回收站
1. **块存储动态 QoS**：
   * 直接调用 SPDK 原生 `bdev_set_qos_rate_limits` JSON-RPC，实时控制单卷的：
     * `rw_ios_per_sec`（总 IOPS 上限）
     * `rw_mbytes_per_sec` / `r_mbytes_per_sec` / `w_mbytes_per_sec`（总带宽及读写分离带宽上限）
   * 支持在线热调整，毫秒级生效，无抖动。
2. **块存储 CoW 快照（联动可选 S3 稀疏卸载）**：
   * **热快照与克隆**：调用 SPDK `bdev_lvol_snapshot` 或外部快照 `esnap` 机制，`O(1)` 冻结原只读快照层并将新增写入导向新增量层，支持从任意快照秒级克隆新可读可写卷（`bdev_lvol_clone`）。
   * **可选 S3 冷快照卸载**：对于超过冷却期（如 24 小时）的只读历史快照底层镜像文件（`esnap/<snap_id>.img`），若已配置后端 S3，`arcd` 自动按 `4MiB` 稀疏块（跳过全零未分配块）上传至 S3，并对全闪镜像文件执行 `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` 打洞释放全闪空间；当需要挂载或回滚该历史冷快照时，通过 `arcd` 按需透明水合回填。
3. **块存储回收站（10ms 无损恢复）**：
   * 租户调用删卷接口时：**绝不立即销毁 `lvol` 数据**，控制面仅通过 `nvmf_subsystem_remove_ns` 从 Subsystem 卸载该 Namespace（立刻切断客户端读写），并将卷状态文件移入 `block/.arc_trash/<vol_id>.deleted` 记录过期时间。
   * 保留期内执行恢复命令仅需重新执行 `nvmf_subsystem_add_ns`，**10 毫秒内满血恢复上线**；超过保留期后由后台 Reaper 真正调用 `bdev_lvol_delete` 释放全闪与 S3 快照块。

---

## 3. 对象存储协议：S3 over TCP & S3 over RDMA

在网关节点内置轻量无状态 **Rust S3-RDMA Gateway**，支持两种桶模式：
* **统一视图桶（Unified Namespace Bucket）**：直接映射至 `/mnt/flash/tenants/<tenant>/fs/<dir>`，实现 **“S3 写入对象，NFSv3/v4.2 原样读取；NFS 产出结果，S3 原样拉取”**，共享同一套目录配额、QoS 与监控。
* **独立对象桶（Dedicated Bucket）**：存放在 `/mnt/flash/tenants/<tenant>/s3/<bucket>`，专供纯云原生对象应用使用。

### 3.1 S3 over TCP 与双模 S3 over RDMA 架构
为兼顾存量 S3 SDK 零改造提速与 AI 大模型极致带宽需求（如百 GB Checkpoint 读写、推理 KV-Cache 卸载），同时提供两套 RDMA 通路：

| 传输模式 | 客户端接入方式 | 底层数据通路原理 | 适用场景与性能表现 |
| :--- | :--- | :--- | :--- |
| **1. 标准 S3 over TCP** | 任意原生 S3 SDK (`boto3` / `aws-cli` / `s3fs`) | 标准 HTTP/1.1 & HTTP/2 Socket + `sendfile` 内核零拷贝 | 通用兼容场景，千兆~25G 网络开箱即用 |
| **2. 透明 S3 over RDMA (`SMC-R`)** | **零代码修改**：客户端通过 Linux 内核 `smc_run <app>` 启动原 S3 程序 | 基于 Linux 内核 **RFC 7609 SMC-R**：TCP 三次握手协商后自动将字节流无缝切换至 RoCE 网卡 RMB 共享内存环 | 无法改造源码的传统 S3 应用，在 100G RoCE 下吞吐提升 2~4 倍、CPU 降低 50% |
| **3. 原生分离面 S3 over RDMA (`Verbs Split-Plane`)** | 集成轻量 `arc-s3-rdma` 客户端库（兼容 Python/C++，支持 GPUDirect） | **控制面与数据面分离**：SigV4 鉴权、`LIST/HEAD/DELETE` 走轻量 HTTP；`GET/PUT` 大对象时 Header 携带客户端注册内存/显存地址（`x-arc-rdma-rkey/vaddr`），网关直接用 `libibverbs` 发起单边 **`RDMA_WRITE` / `RDMA_READ`** 直传全闪 `mmap` 页 | AI 大模型训练加载、Checkpoint 秒级落盘、GPU 显存直通（GPUDirect RDMA），单机线速跑满 **200G/400G RoCE** |

### 3.2 S3 协议回收站（`.arc_s3_trash` —— 免多版本膨胀的防删库护盾）
传统 S3 防误删依赖开启 Bucket Versioning，但在高频覆写场景下会产生海量历史版本拖慢 `LIST` 并撑爆容量。ArcIO 提供轻量化 **S3 软删除回收站**：
1. **DELETE 原子软删**：当客户端发起 `DeleteObject` 或批量 `DeleteObjects` 时，S3 网关将底层文件 `O(1)` 原子 `rename` 至该桶隐藏的 `.arc_s3_trash/<YYYY-MM-DD>/<encoded_key>.<del_ts>`，向客户端正常返回 `204 No Content`。
2. **零全闪驻留开销**：若已接入后端混闪 S3，`.arc_s3_trash` 中的对象自动异步归档至后端廉价 S3 并清空全闪数据块。
3. **灵活恢复与过期清理**：提供 S3 兼容扩展接口（`GET /<bucket>?trash` 列出回收站对象、`POST /<bucket>/<key>?restore` 原位恢复）以及 `arcctl s3-trash restore --bucket b1 --prefix train/` 批量反悔恢复，到期自动物理清除。

### 3.3 细粒度 S3 IAM / 无状态 STS、跨协议身份对齐与事件通知
1. **零数据库子账号与无状态 STS**：在 `.arc_ctrl/iam/<tenant>.json` 中支持租户内多子账号、Bucket/Prefix 级读写与禁删策略，以及基于 `HMAC-SHA256` 自包含载荷签名的标准 `AssumeRole` 临时凭证（任意网关纯内存验签，`< 200ns`）。
2. **S3 ↔ NFS/CSI 属主无缝对齐**：每个 S3 子账号关联租户内 POSIX `uid / gid` 与默认 `umask`；通过 S3 向统一视图桶写入对象时自动落盘为 `BaseUID + uid`，消除 NFS/K8s Pod 侧跨协议访问的权限属主错乱。
3. **S3 Object Lock 与事件总线**：原生兼容 `x-amz-object-lock-mode`（底层统一映射为 `user.arc.worm`），并支持将对象/文件增删事件微批推送至 HTTP Webhook / Kafka / NATS 驱动下游 MLOps 流水线。
