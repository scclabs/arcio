# ArcIO

**ArcIO**（**A**gnostic **R**DMA **C**onverged **I/O**，中文代号：**电弧**）是一套完全解耦底层硬件厂商、**无外部数据库（Zero-DB）与无外部协调器（Zero-etcd）**的高性能多租户统一存储虚拟化与冷热分层网关平台。

它以**任意全闪高性能共享文件系统**（GPFS / VastData / CephFS / 高端全闪 NAS 等标准 POSIX 共享挂载）作为**必选核心热底座**，将**任意混闪 S3 兼容对象存储**作为**可选插拔式容量扩展层**，对外统一提供 **NFS v3/v4.2、NVMe-oF、S3（全协议支持 TCP 与 RDMA）** 服务，并以极简架构交付企业级多租户隔离、目录级配额与 QoS、实时可观测性、回收站及毫秒级快照能力。

---

## 核心特性矩阵

| 维度 | 核心能力 | 极简与高性能实现要点 |
| :--- | :--- | :--- |
| **底层契约** | **必选任意全闪 POSIX + 可选任意 S3** | 无 S3 时作为纯全闪多协议统一存储运行；接入 S3 后在线解锁冷数据、快照与回收站自动卸载（节省 80%+ 全闪容量） |
| **文件服务** | **NFS v3 & NFS v4.2 (TCP / NFSoRDMA)** | 复用 Linux `knfsd` + `arcd`（`FUSE Passthrough` 内核直通），支持租户 `root` 挂载、目录 Quota/QoS、`.arc_trash` 回收站与 `O(1)` 世代快照 |
| **块存储服务** | **NVMe/TCP & NVMe/RDMA (ANA 多路径)** | 复用 Intel `SPDK nvmf_tgt` + `io_uring` 全闪稀疏文件，原生支持卷级 IOPS/带宽 QoS、CoW 快照（冻结快照块自动下沉 S3）与 10ms 软删回收站 |
| **对象服务** | **S3 over TCP & S3 over RDMA** | 双模 RDMA（Linux `SMC-R` 零改代码加速 + HTTP 控制面 / `libibverbs` 单边 RDMA 零拷贝数据面），支持与 NFS 共享目录视图及 `.arc_s3_trash` 防删库回收站 |
| **混闪双态下沉** | **小文件聚合 + 存量 S3 原样直通** | 冷小文件按**同父目录**打包为标准未压缩 `64MB .tar`（免后台碎片 GC，支持单次 Range 直读与节点 `/dev/shm` 整包预取）；存量 S3 桶支持 1:1 原名空壳映射；冷读流式直返不回刷全闪 |
| **Kubernetes CSI** | **原生单二进制 `csi.arcio.io`** | 文件卷本机 VFS Bind-Mount（跳过 NFS 回环），块卷本机 `ublk` 零烧核直挂；支持 PVC 注解声明式下发 Quota / 动态热更 QoS / `VolumeSnapshot` / 软删回收站 |
| **零新增网关部署** | **下沉可信底座（0 专机采购）** | K8s 宿主机 DaemonSet / KVM Hypervisor `virtio-fs` / 裸金属本机 DPU 卸载均 **0 额外硬件、0 网络转发跳数**；仅无 DPU 裸金属走混部轻量微网关 Pod |
| **极致低资源开销** | **常驻内存 `< 48 MiB` · 空闲 CPU `≈ 0%`** | 单进程多租户挂载多路复用、消灭 FUSE 双份页缓存、`MADV_DONTNEED` 弹性归还预取内存池、`ublk`/SPDK 动态中断休眠告别空转烧核 |
| **多租户治理** | **租户 `root` 安全隔离 + 目录级 Quota/QoS** | 私有 Mount NS + `openat2(RESOLVE_IN_ROOT)` + `MOUNT_ATTR_IDMAP` UID 段位偏移；目录级三元原子配额；自适应双档位 Meta/Data QoS |
| **主动编排与高级保护** | **并发预热 / Pinning / 可写克隆 / WORM / 异地灾备** | 无锁哈希分片多机并发 `warmup`、`user.arc.pin` 热钉住与规则化 ILM；十亿文件毫秒级零拷贝可写克隆；WORM Object Lock 与防勒索自动快照熔断；Epoch 日志零扫盘异步灾备 |
| **安全合规与无损运维** | **细粒度 IAM/STS · 分帧加密 · 无感热升级** | 零数据库 S3 子账号/无状态 STS 与 S3↔POSIX UID/ACL 对齐；支持 Range 直读的 `64KiB` 分帧 KMS 信封加密与 `XXH3` 巡检；无锁防篡改审计日志；FUSE `FDSTORE` + `ublk` Recovery 热升级 |
| **可观测与协同** | **零 DB / 零 etcd / 零扫盘实时监控与自助体验** | 依靠 `/mnt/flash/.arc_ctrl/stats/node_{i}.slot` 无锁 32KB 槽位实现毫秒级跨节点配额汇聚、Prometheus 指标导出，以及容器内免特权虚拟 `xattr`（`user.arc.vstat/vquota`）租户自助查询 |

---

## 总体架构概览

```mermaid
flowchart TB
    subgraph Clients["多租户客户端接入 (支持每租户独立 root 权限)"]
        C_NFS["文件客户端<br/>NFS v3 / v4.2 (TCP & NFSoRDMA)<br/>K8s CSI / VirtioFS 直通"]
        C_NVME["块存储客户端<br/>NVMe/TCP & NVMe/RDMA<br/>(ANA 多路径高可用)"]
        C_S3["对象客户端<br/>S3 over TCP / SMC-R<br/>S3 Verbs 单边 RDMA"]
    end

    subgraph Gateways["ArcIO 无状态横向扩展网关集群 (Active-Active Gateways / Host Agents)"]
        direction LR
        P_NFS["Linux knfsd + arcd<br/>Passthrough / Splice 双档位"]
        P_NVME["SPDK nvmf_tgt<br/>bdev_uring + lvol/esnap + QoS"]
        P_S3["Arc S3-RDMA Gateway<br/>目录互通 + .arc_s3_trash"]
        GOV["统一治理核心 (arcd core)<br/>Idmap UID偏移 · 目录三元Quota · 分层令牌桶QoS · O(1)快照/回收站 · 32KB无锁槽位监控"]
    end

    subgraph Tiers["厂商无关底层存储池 (Hardware-Agnostic Storage Pool)"]
        FLASH["【必选底座】任意全闪高性能共享文件系统 (/mnt/flash)<br/>GPFS / VastData / CephFS / 高端全闪 NAS<br/>承载：100% 活跃热数据 · 活跃块卷 · 全量 Inode 空壳存根 · 32KB 协同槽位"]
        S3["【可选扩展】任意混闪 S3 对象存储 (s3://)<br/>按需挂载即刻激活：同目录 64MB .tar 小文件聚合 · 存量 S3 1:1 原样映射<br/>三级回收站数据 · 文件历史快照块 · 块存储冻结只读快照"]
    end

    C_NFS <--> P_NFS
    C_NVME <--> P_NVME
    C_S3 <--> P_S3
    P_NFS & P_NVME & P_S3 --- GOV
    GOV <==>|"标准 POSIX (热读写 / 存根 / 槽位)"| FLASH
    GOV -.->|"标准 S3 API (异步冷化 / Range 流式读)"| S3
```

---

## 系统标识符与命名规范

| 类别 | 规范定义 | 说明 |
| :--- | :--- | :--- |
| **核心二进制** | `arcd` / `arcctl` | `arcd` 为统一存储引擎守护进程（可选内嵌 CSI 与轻量控制台）；`arcctl` 为集群管控 CLI |
| **全闪协同控制区** | `/mnt/flash/.arc_ctrl/` | 存放全局策略表 `policies.json`、统计槽 `stats/node_<id>.slot`、租户子账号策略 `iam/`、下沉预写日志 `wal/`、审计归档 `audit/` 与灾备变更日志 `journal/` |
| **租户物理根目录** | `/mnt/flash/tenants/<tenant_id>/` | 下辖 `fs/`（文件与统一对象视图）、`block/`（SPDK 逻辑卷与快照链）、`s3/`（独立对象桶） |
| **快照与回收站目录** | `.arc_snap/` · `.arc_trash/` | 用户可见只读快照视图为 `.snap/`（底层增量存放于 `.arc_snap_store/`）；文件与对象回收站位于 `.arc_trash/` |
| **POSIX 扩展属性** | `user.arc.*` | `policy`（策略锚点）、`tier`（冷数据定位与校验和）、`epoch`（快照世代）、`pin`（热钉住）、`clone_src`（可写克隆基线）、`worm`（防篡改锁）、`monitor`（动态监控）及 `vstat/vquota/vcmd`（租户自助虚拟属性） |
| **NVMe-oF NQN** | `nqn.2026-12.io.arcio:<tenant>:<vol>` | 每租户独立 Subsystem NQN 与 DH-HMAC-CHAP / Host NQN 白名单鉴权 |

---

## 快速体验示例（`arcctl` CLI 设计预览）

```bash
# 1. 创建租户（自动分配 UID 偏移段 1000000..1999999，支持 NFS root 挂载与独立 S3/NVMe 凭证）
arcctl tenant create tenant-ai --flash-root /mnt/flash/tenants/tenant-ai --nfs-cidr 10.20.0.0/16

# 2. 对任意子目录设置三元配额（总逻辑容量 100TiB、全闪热水位 15TiB、最大文件数 5 亿）
arcctl quota set /tenant-ai/datasets \
  --logical-size 100Ti --flash-size 15Ti --max-inodes 500000000

# 3. 对子目录设置 Meta QoS 与 Data QoS（热修改秒级生效，未设 Data 上限的目录自动走内核 Passthrough）
arcctl qos set /tenant-ai/scratch-jobs \
  --meta-iops 8000 --data-bw 1500MiB/s --data-iops 20000

# 4. 毫秒级创建十亿文件目录的 O(1) 快照，或从回收站一键恢复误删目录
arcctl snap create /tenant-ai/datasets --name before-clean-v1
arcctl trash restore /tenant-ai --match "datasets/imagenet_val/*"

# 5. 创建支持 NVMe/RDMA、原生 QoS 与快照的块存储卷
arcctl block create tenant-ai/pg-data --size 4Ti --transport rdma --iops 100000 --bw 2GiB/s

# 6. 在线挂载可选混闪 S3 容量层（自动对冷目录开启 64MB .tar 小文件聚合，回收站与历史快照优先下沉）
arcctl tier attach-s3 --endpoint https://s3-hybrid.internal --bucket arc-cold-pool --pack-size 64MiB

# 7. 训练前跨节点并发预热冷数据集、钉住核心底座模型，或基于快照毫秒级拉出零拷贝可写实验分支
arcctl tier warmup /tenant-ai/datasets/multimodal-100tb --mode flash --max-bw 20GiB/s
arcctl tier pin /tenant-ai/models/deepseek-v3-base --permanent
arcctl clone create /tenant-ai/datasets@before-clean-v1 /tenant-ai/exp/branch-lora
```

---

## 设计文档索引

| 文档 | 内容摘要 |
| :--- | :--- |
| [docs/architecture.md](docs/architecture.md) | 总体设计哲学、必选全闪+可选 S3 物理布局、薄存根（Thin-HSM）架构、同目录 `64MB .tar` 聚合与存量 S3 原样映射、**极致性能优化与 `< 48MiB` / 零空转 CPU 资源控制**及 32KB 无锁槽位协议 |
| [docs/kubernetes-csi-and-deployment.md](docs/kubernetes-csi-and-deployment.md) | **破局“零新增网关硬件 vs 多租户 `root` 硬隔离”四类算力部署拓扑**，以及原生 **Kubernetes CSI (`csi.arcio.io`)** 本机直通加速（VFS Bind-Mount + `ublk`）、StorageClass/PVC/Snapshot 规范 |
| [docs/protocols-and-protection.md](docs/protocols-and-protection.md) | NFS v3/v4.2（`knfsd` + NFSoRDMA）、块存储（`SPDK` NVMe/TCP & RDMA + ANA 高可用）、对象存储（S3/TCP + `SMC-R` / `Verbs` 双模 RDMA）协议栈设计，以及三协议快照与回收站完整状态机 |
| [docs/multitenancy-qos-observability.md](docs/multitenancy-qos-observability.md) | 租户 `root` 挂载安全边界、目录级三元 Quota 跨节点预支算法、自适应双档位 Meta/Data QoS、Prometheus 零扫盘监控指标字典与分阶段研发路线图 |
| [docs/extended-features-plan.md](docs/extended-features-plan.md) | **常见扩展功能建议与工程实施方案**：主动预热/Pinning/ILM、FUSE `FDSTORE` 无损热升级与自愈对账、细粒度 S3 IAM/STS 与跨协议 ACL 对齐、无锁合规审计、目录级零拷贝可写克隆、WORM 防勒索、`64KiB` 分帧信封加密、Epoch 增量灾备与虚拟 `xattr` 租户自助体验 |

---

## License

Apache License 2.0，详见 [LICENSE](LICENSE)。
