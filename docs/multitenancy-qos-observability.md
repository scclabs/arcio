# 多租户 `root` 隔离、目录级 Quota/QoS 与可观测性设计

本文档详细定义 **ArcIO** 在多租户共享环境下的安全信任边界（支持每租户独立 `root` 用户满权限挂载）、目录级跨层三元 Quota 算法、目录级自适应双档位 Meta/Data QoS 引擎、按租户与目录维度的零扫盘监控体系，以及工程落地路线图。

---

## 1. 多租户 `root` 安全挂载与隔离模型

当要求 **“每个租户均可以 `root (uid=0)` 用户挂载并自由执行 `chown/chmod/mknod`”** 时，客户端操作系统若由租户掌控（如租户独立物理机或独立内核 VM），则**客户端内核不再可信**。ArcIO 将安全隔离、配额与 QoS 100% 收敛在**受信任边界（宿主机 Host OS 或网关集群）**内强制执行。

### 1.1 “零新增网关硬件”与多租户统一信任边界（四类算力全覆盖）
完整的部署决策矩阵与 CSI 规范参见 [kubernetes-csi-and-deployment.md](kubernetes-csi-and-deployment.md)，核心原则是将 `arcd` 下沉到**距离计算最近、但租户 `root` 无法触及的可信层**：
1. **K8s 容器集群（0 新增硬件 · 0 网络跳数）**：`arcd` 作为受控宿主机 DaemonSet 运行（底层 `/mnt/flash` 仅挂载于 `arcd` 私有 Mount Namespace 内，宿主机常规路径亦不可见）；CSI 通过本机 VFS Bind-Mount（文件）与内核 `ublk`（块）注入租户 Pod，容器内 `root` 享受完整权限且无法绕过宿主机 Quota/QoS。
2. **多租户 KVM 虚拟机（0 新增硬件 · 0 网络跳数）**：`arcd` 运行在宿主机 Hypervisor OS，通过 `virtio-fs` DAX 共享内存页与 `vhost-user-blk/nvme` 向 Guest VM 暴露存储，硬件虚拟化边界天然隔离 Guest 内核 `root`。
3. **配智能网卡（DPU/SmartNIC）的裸金属（0 新增服务器）**：将超轻量 `arcd`（`< 48MiB` 内存）卸载至本机 DPU 独立 ARM OS，通过 PCIe 硬件虚拟化向租户裸金属主机暴露本地 NVMe / 文件挂载，主机 X86 `root` 无法入侵 DPU。
4. **普通网卡裸金属 / 外部异构客户端（超融合混部微网关 · 0 专机采购）**：在现有 K8s 管理/存储富余节点上混部少量无状态 `arcd-gw` Pod，仅针对该部分外部主机导出 **NFSoRDMA / NVMe-RDMA / S3-RDMA**，物理隔离底层存储网。

### 1.2 防路径逃逸与零开销 UID 段位偏移（UID Shifting）
* **系统调用级防逃逸**：`arcd` 打开任何租户底层路径时，统一使用 Linux 内核 **`openat2(tenant_root_fd, rel_path, RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS)`**，从内核 VFS 层根除任何 `../` 穿越或恶意软链跨租户读取可能。
* **每租户百万级 UID/GID 独立地址段**：
  * 分配公式：`Flash_UID = (Tenant_Numeric_ID * 1,000,000) + Tenant_UID`（每个租户独享 `0 ~ 999,999` 完整 UID/GID 空间）。
  * 例如：租户 1 的 `root (0)` 在底层全闪上落盘为 `1000000`；租户 2 的 `root (0)` 落盘为 `2000000`。两者在自身挂载视角内看到的均是原生 `uid=0 (root)`，且可执行任意 `chown` 而绝不与其他租户冲突。
  * **内核硬件级加速**：在 Linux Kernel 5.12+ 节点上，`arcd` 直接对租户底层目录挂载调用 **`mount_setattr(..., MOUNT_ATTR_IDMAP)`** 创建内核 Idmapped Mount，UID/GID 加减偏移由内核 VFS 零耗时自动完成。

---

## 2. 目录级三元 Quota 设计（解决冷数据下沉后的配额失真）

### 2.1 为什么底层全闪原生目录配额不够用？
一旦启用了可选 S3 分层，一个写入了 `50 TiB` 数据的目录可能有 `45 TiB` 已打包下沉至 S3 并通过 `ftruncate(0)` 释放了全闪块。底层全闪存储的原生 Project Quota 只能看到剩下的 `5 TiB` 物理块，无法限制租户无限制向 S3 倾倒数据。

### 2.2 策略锚点目录（Policy Root）与三元原子账本
ArcIO 不为数千万普通子目录维护冗余状态，仅对管理员设置了策略的**锚点目录**打上 `user.arc.policy = "<policy_id>"`（支持“租户根目录 → 部门子目录”两级嵌套继承；内存 Dentry 缓存 `Inode -> [TenantPolicyID, DirPolicyID]`，查找复杂度 `O(1)`）：

每个 `PolicyID` 同时独立管控三个维度的配额：
1. **总逻辑容量配额（`max_logical_bytes`）**：等于 `全闪热数据字节 + 已下沉 S3 冷数据字节`（可配置是否包含 `.arc_trash` 与 `.arc_snap_store`）。当 `write()` 或新建导致超出此上限时，**5 纳秒内直接返回 `-EDQUOT`（Disk quota exceeded）**。
2. **全闪热驻留配额（`max_flash_bytes`）**：限制该目录最多可占用的昂贵全闪物理容量。**超限时绝不报错中断业务写入**，而是立即置位该目录的 `high_watermark` 标志，唤醒后台 `Tiering Worker` 优先将该目录下的温冷文件淘汰下沉至后端 S3（若未接入后端 S3，则等同于硬容量上限返回 `-EDQUOT`）。
3. **最大文件/目录数配额（`max_inodes`）**：`create / mkdir / mknod / symlink` 时原子校验，超限返回 `-EDQUOT`，彻底防御异常脚本产生亿级空文件炸弹。

### 2.3 跨节点无锁配额同步与临近满额精准收紧算法
结合 `.arc_ctrl/stats/node_<id>.slot` 每秒无锁汇聚机制：
* **常规宽松期（全局已用 `< 95%` 配额）**：各网关/宿主机节点在本地内存通过 `AtomicI64` 无锁扣减增量，每秒写入本机 32KB 槽位文件并汇总其他节点槽位更新全局基线——**写入热路径 0 跨网同步、0 锁等待**。
* **临近满额收紧期（全局已用 `>= 95%` 配额）**：节点自动切换为**小步长预支票据模式（Quota Token Lease）**——对 `/mnt/flash/.arc_ctrl/leases/<policy_id>.lease` 加微秒级 `flock` 每次仅预支剩余额度的 `1/2N`（如 `64MiB` 容量块与 `1,000` 个 Inode），预支耗尽再续领，确保多节点并发逼近 `100%` 红线时的全局误差严格收敛在 MB 级以内。

---

## 3. 目录级 Meta QoS 与 Data QoS（自适应双档位引擎）

ArcIO 支持按租户与任意子目录同时设置 **元数据 QoS（`meta_iops`）** 与 **数据吞吐/IOPS QoS（`data_bps`、`data_iops`）**，并在架构上完美解决了“`FUSE Passthrough` 内核直通与用户态流量整形的矛盾”。

### 3.1 分层无锁令牌桶（Hierarchical Lock-Free Token Bucket）
每个请求携带所属的 `[DirPolicyID, TenantPolicyID]` 依次通过目录桶与租户总桶校验：
* **Meta QoS 成本权重**：`lookup / getattr / open / access = 1 token`；`create / mkdir / unlink / rename / setattr = 2 tokens`；`readdirplus(K entries) = max(1, K / 32) tokens`。
* **异步平滑整形（Non-Blocking Traffic Shaping）**：当某目录突发超出 `meta_iops`（例如某任务恶意并发 `find` 扫盘）导致令牌透支时，计算所需等待微秒数 `wait_us = deficit / rate`，在 Rust Tokio 异步协程中执行 `tokio::time::sleep(wait_us).await`——**不阻塞底层 OS 工作线程**，其他健康租户和兄弟目录的请求继续零延迟并行处理。

### 3.2 Data QoS 动态双档位机制（兼顾未限流极速与限流精准）

```mermaid
flowchart LR
    OPEN["客户端发起 open(file)"] --> CHK{"检查所属目录及租户<br/>是否配置了 Data QoS 上限?"}
    CHK -->|"未配置上限 (默认极速档)"| FAST["激活 FUSE Passthrough<br/>移交底层全闪 fd 给 Linux 内核<br/>后续 read/write 100% 内核零拷贝直通"]
    CHK -->|"已配置 MB/s 或 IOPS 上限 (限流档)"| CAP["保持代理句柄 (不开启 Passthrough)<br/>采用 Linux splice() 内核管道零拷贝转发<br/>每次 I/O 精确扣减目录+租户字节令牌桶"]
```

* **统一冷热流量计费**：在限流档下，无论该次 `read()` 命中的是底层全闪文件、节点内存 `.tar` 预取缓存，还是穿透拉取远端混闪 S3，均统一扣减同一套目录 Data 令牌桶；同时后台 `Tiering Worker` 也按租户独立的后台带宽配额限速，防止冷化归档抢占前台业务带宽。
* **在线平滑切换**：管理员随时通过 `arcctl qos set` 新增或取消某目录的 Data QoS，1 秒内同步至所有节点，新打开的文件描述符自动切入对应档位。

---

## 4. 按租户与目录的性能及容量实时监控体系

### 4.1 动态目录打标纳管（杜绝 Prometheus 高基数崩溃）
* 默认自动采集并导出：**所有租户级（Tenant）**、**所有已设 Quota/QoS 的策略目录级（Policy Directory）**、**所有块存储卷（NVMe Volume）** 及 **所有对象桶（S3 Bucket）** 的完整指标。
* **任意子目录一键动态监控**：无需设置配额或重启服务，运维或租户 `root` 只需对任意关心的业务子目录执行：
  ```bash
  arcctl monitor enable /tenant-ai/exp/run-42
  # 等价于底层打标 setfattr -n user.arc.monitor -v "1" ...
  ```
  `arcd` 即刻将其注册为独立统计锚点，实时输出该子目录的容量与 IOPS/带宽曲线；任务结束后 `arcctl monitor disable` 即可回收指标维度，将 Prometheus 时间序列基数严格控制在安全范围内。

### 4.2 核心 Prometheus 指标字典（零扫盘、单端点全局汇聚）
所有工作线程采用 **Thread-Local 分片无锁计数器** 更新本机指标，每秒刷入 `.arc_ctrl/stats/node_<id>.slot`。Prometheus 抓取任意一台网关的 `:9108/metrics` 即可获取集群聚合及分节点指标：

| 指标名称 | 标签维度 (Labels) | 类型 | 监控含义与运维价值 |
| :--- | :--- | :--- | :--- |
| `arc_capacity_logical_bytes` | `tenant`, `scope` (`dir\|vol\|bucket`), `target` | Gauge | 目标总逻辑已用容量（全闪热数据 + S3 冷数据总和） |
| `arc_capacity_flash_bytes` | `tenant`, `scope`, `target` | Gauge | 当前实际占用的**全闪物理容量** |
| `arc_capacity_s3_bytes` | `tenant`, `scope`, `target` | Gauge | 已卸载至**可选混闪 S3 的冷容量**（可直观计算闪存节省率） |
| `arc_capacity_trash_bytes` | `tenant`, `proto` (`fs\|block\|s3`) | Gauge | 三大协议回收站当前占用的待清理总逻辑容量 |
| `arc_capacity_inodes` | `tenant`, `target` | Gauge | 目录树当前总文件与子目录 Inode 数量 |
| `arc_quota_limit_bytes` | `tenant`, `target`, `kind` (`logical\|flash`) | Gauge | 配置的配额红线，配合已用量直接配置告警阈值（如 `>85%`） |
| `arc_meta_ops_total` | `tenant`, `target`, `op` (`open\|stat\|create\|unlink\|readdir`) | Counter | 目录级实时元数据吞吐 OPS |
| `arc_meta_latency_seconds` | `tenant`, `target`, `op` | Histogram | 目录级元数据 P50 / P95 / P99 响应延迟分布 |
| `arc_data_bytes_total` | `tenant`, `scope`, `target`, `rw` (`read\|write`), `tier` (`flash\|ram_pack\|s3`) | Counter | 按**命中层级**拆分的实时读写吞吐（直观评估内存整包预取与全闪命中率） |
| `arc_data_iops_total` | `tenant`, `scope`, `target`, `rw` | Counter | 目录 / 块卷 / S3 桶实时数据面 IOPS |
| `arc_qos_throttled_seconds_total` | `tenant`, `target`, `qos_type` (`meta\|data`) | Counter | **核心排障指标**：因触达目录/租户 QoS 上限而被平滑限流等待的累计时长 |

---

## 5. 分阶段工程研发路线图（高复用、快交付）

整套平台复用成熟内核与工业界标准组件（`Linux knfsd`、`FUSE Passthrough`、`Idmapped Mount`、`SPDK nvmf_tgt`、`Linux SMC-R`）比例超过 **85%**，自研核心Rust代码量控制在 **5,000 行以内**：

1. **阶段一（M1：全闪统一多租户内核与 NFS 服务）**
   * 实现 `arcd` 基础框架（基于 `passthrough_hp` + `RESOLVE_IN_ROOT` + `MOUNT_ATTR_IDMAP`）、32KB 无锁槽位协同协议；
   * 交付目录级三元 Quota、自适应双档位 Meta/Data QoS、`.arc_trash` 文件回收站、`O(1)` Epoch 文件快照及 Prometheus 导出器；打通 `knfsd` NFSv3/v4.2 (TCP/NFSoRDMA) 与 K8s CSI。
2. **阶段二（M2：可选混闪 S3 双态分层插件）**
   * 上线后台 `Tiering Worker`（同目录 `64MiB` 未压缩 `.tar` 小文件聚合 + 存量 S3 `1:1` 空壳导入与 Multipart 回刷）；
   * 实现冷读流式 Range 直返（不回刷全闪）与计算节点内存 `/dev/shm` 整包预取池；打通回收站与历史快照优先下沉策略。
3. **阶段三（M3：SPDK 块存储与双模 S3-RDMA 融合）**
   * 集成 `SPDK nvmf_tgt` 控制平面（NVMe/TCP & RDMA 导出、多网关 ANA 故障切换、卷 QoS、块软删回收站及只读 `esnap` 稀疏块下沉 S3）；
   * 上线内置无状态 Rust S3 网关（支持与 NFS 共享目录视图、`.arc_s3_trash` 软删除、`SMC-R` 透明加速及 `libibverbs` 单边 RDMA 大对象直传）。
