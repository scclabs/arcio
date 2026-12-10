# Kubernetes CSI 架构与“零新增网关硬件”多租户部署指南

本文档重点解决两个核心工程落地问题：
1. **如何在不采购专用存储网关硬件的前提下，依然保证多租户（含租户 `root` 权限）的绝对安全隔离？**
2. **ArcIO 如何原生深度集成 Kubernetes CSI（`csi.arcio.io`），实现文件与块存储的动态置备、配额/QoS 声明式下发、快照与防误删回收站？**

---

## 1. 破局“新增网关硬件 vs 客户端多租户隔离”：分场景混合部署拓扑

传统架构之所以陷入两难，是因为混淆了**“业务工作负载运行环境”**与**“基础设施受信任边界（Trusted Computing Base, TCB）”**：
* 如果采购独立网关服务器集群：需要额外投入服务器与双倍 200G/400G RDMA 网卡成本，且增加一跳网络转发延迟，网关总带宽易成瓶颈。
* 如果把密钥和底层全闪总挂载点直接放进**租户拥有内核 `root` 的环境**：租户可轻易逃逸越权并绕过 Quota/QoS。

**核心解法**：**把 `arcd` 下沉到“距离计算最近、但租户 `root` 无法触及的那一层可信底座”上**。结合极致资源优化（单节点常驻内存 `< 48 MiB`，空闲 CPU `≈ 0%`），**90%~100% 的算力场景无需采购任何独立网关服务器**：

```mermaid
flowchart TB
    subgraph T1["场景一：Kubernetes 容器集群 (占 AI/云原生 80%+ 算力) —— 0 新增硬件"]
        POD["租户 Pod (容器内拥有 root 权限)<br/>受限于 Mount/User NS 与 Seccomp"]
        HOST1["受控计算宿主机 OS (运行单个 arcd CSI DaemonSet)<br/>私有 Mount NS 持有 /mnt/flash · 执行 Quota/QoS/Idmap"]
        POD <==>|"本机 VFS Bind-Mount (文件)<br/>本机 ublk io_uring (块)<br/>0 网络跳数"| HOST1
    end

    subgraph T2["场景二：多租户 KVM 虚拟机集群 (租户拥有 Guest 内核 root) —— 0 新增硬件"]
        VM["租户 Guest VM (拥有独立内核 root)"]
        HOST2["受控宿主机 Hypervisor OS (运行单个 arcd)<br/>隔离底层存储网络与 S3 凭证"]
        VM <==>|"virtio-fs DAX 共享内存页 (文件)<br/>vhost-user-blk/nvme (块)<br/>0 网络跳数"| HOST2
    end

    subgraph T3["场景三：物理裸金属租赁 (租户独占主机 X86 内核 root)"]
        BM_DPU["方案 3A (有智能网卡)：本机 DPU/SmartNIC ARM 核运行 arcd<br/>通过 PCIe 硬件虚拟化向主机暴露本地 NVMe / VirtioFS —— 0 新增服务器"]
        BM_GW["方案 3B (普通网卡裸金属)：在 K8s 管理/存储富余节点混部轻量 arcd-gw Pod<br/>仅服务少量裸金属 (NFSoRDMA / NVMe-RDMA / S3-RDMA) —— 0 专机采购"]
    end
```

### 四种算力形态部署决策对照表

| 算力交付形态 | 租户 `root` 权限范围 | `arcd` 部署位置 | 是否需要新增网关硬件 | 网络跳数与性能表现 | 多租户安全隔离强度 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. K8s 容器集群** | 容器内 `root` | 计算节点宿主机 `DaemonSet` | **不需要（0 新增）** | **0 额外网络跳**（本机内核直通，千节点聚合带宽线性扩展） | **极高**（私有 Mount NS + `RESOLVE_IN_ROOT` + `MOUNT_ATTR_IDMAP`） |
| **2. KVM 虚拟机** | Guest OS 内核 `root` | 宿主机 Hypervisor OS | **不需要（0 新增）** | **0 额外网络跳**（`virtio-fs` / `vhost-user` 共享内存直通） | **极高**（KVM 硬件虚拟化边界，虚机不通底层存储网） |
| **3. 裸金属（配 DPU）** | 主机 X86 内核 `root` | 本机 BlueField 等 DPU 独立 ARM OS | **不需要（0 新增）** | **0 额外网络跳**（PCIe DMA 硬件卸载，不占主机一分 CPU） | **物理级**（主机 `root` 无法入侵 DPU 独立系统与存储 VLAN） |
| **4. 裸金属（无 DPU）/ 外部传统客户端** | 主机 X86 内核 `root` | **超融合寄生部署**：利用现有 K8s 节点/存储节点混部 `arcd-gw` Pod | **不需要采购专机**（仅当外部裸金属极多时按需扩网关节点） | 1 跳 RDMA 转发（`NFSoRDMA` / `NVMe-RDMA` / `S3-RDMA`） | **极高**（客户端与底层 `/mnt/flash` 物理网络隔离） |

> **关键安全加固细则（针对 K8s 宿主机 CSI 模式）**：
> 1. 宿主机上的底层 `/mnt/flash` **不在宿主机根命名空间（Root Mount Namespace）公开挂载**，而是仅在 `arcd` DaemonSet 容器的**私有挂载命名空间（Private Mount Propagation）**内挂载；即便某个普通容器发生局部目录泄露，宿主机常规路径下也根本不存在 `/mnt/flash` 总入口。
> 2. 禁止给租户业务 Pod 授予 `privileged: true` 或 `hostPID / hostNetwork`（通过 K8s Pod Security Admission `baseline/restricted` 或 ValidatingAdmissionPolicy 强制拦截）。

---

## 2. Kubernetes CSI（`csi.arcio.io`）完整架构设计

ArcIO 将标准 Kubernetes CSI 驱动**直接内嵌于 `arcd` 单二进制中**（通过 `--enable-csi` 启动，无需额外部署一堆笨重的外部存储中间件）。

### 2.1 本机直通加速：跳过 NFS 与 NVMe 网络回环
在 K8s 节点上挂载 PVC 时，`arcd` CSI Node Server **自动采用本机零协议栈开销通路**（而非让本机走 `localhost` NFS 或 TCP NVMe 回环绕一圈）：

1. **文件型 PVC（`volumeMode: Filesystem`，天然支持 `ReadWriteMany` / `ReadWriteOnce`）**：
   * **多租户共享与子目录动态置备**：每个 K8s Namespace 可映射为一个独立 `Tenant`（也可多 Namespace 归属同一 `Tenant`），每个 PVC 对应租户下的独立策略子目录 `/mnt/flash/tenants/<tenant>/fs/pvc-<uuid>`。
   * **跳过 NFS 协议栈直挂**：`NodePublishVolume` 直接将该 PVC 对应的本地 `arcd` 受控挂载子目录（已附带 `MOUNT_ATTR_IDMAP` UID 映射与 `FUSE Passthrough`）**Bind-Mount 到 Pod 目标路径**。相比传统 NFS-CSI 省去整套 SunRPC/XDR/Socket 序列化开销，小文件编译与 PyTorch DataLoader 吞吐提升 **2~3 倍**。
2. **块设备型 PVC（`volumeMode: Block` 或独占高性能 XFS/Ext4 卷）**：
   * **Linux `ublk`（`io_uring` 用户态块设备）零烧核本机挂载**：在 Linux 6.0+ 宿主机上，`arcd` 直接通过内核 **`ublk`** 驱动将 `/mnt/flash/tenants/<tenant>/block/pvc-<uuid>.lvs` 映射为宿主机本地块设备 `/dev/ublkb<N>` 并挂载进 Pod。
   * **对比本机跑 SPDK 轮询的优势**：无需在每台 K8s 计算节点常驻烧满 100% CPU 核心的 DPDK 轮询线程！无 I/O 时 CPU 占用为 **`0.0%`**，有 I/O 时通过 `io_uring` 批量零拷贝直达全闪文件，原生支持卷级令牌桶 QoS、CoW 快照与多节点 Pod 漂移故障接管（Pod 调度到新节点时自动在新节点接管锁并映射 `/dev/ublkb`）。

### 2.2 声明式 Quota、Meta/Data QoS、快照与回收站清单示例

#### （1）StorageClass 定义（支持动态下发默认分层与回收站策略）
```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: arcio-hybrid-rwx
provisioner: csi.arcio.io
reclaimPolicy: Delete          # 触发 DeleteVolume 时由 ArcIO 自动转入 .arc_trash 软删保护！
allowVolumeExpansion: true     # 支持在线秒级扩容目录逻辑配额或块卷大小
parameters:
  protocol: "filesystem"       # 可选 "filesystem" (RWX/RWO) 或 "block" (ublk / nvmeof)
  tenantFromNamespaceLabel: "arcio.io/tenant"
  flashQuotaRatio: "0.20"      # 默认分配 20% 请求容量作为全闪热驻留水位，超出自动后台下沉 S3
  trashRetention: "168h"       # 删除 PVC 后在回收站保留 7 天，防误删集群故障
  s3TieringMode: "tar-pack"    # 可选 "tar-pack" (64MiB 同目录聚合) / "raw-s3" / "disabled"
```

#### （2）PVC 精细化目录配额与在线动态 QoS 注解
```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: llm-train-workspace
  namespace: team-nlp
  annotations:
    arcio.io/max-inodes: "50000000"       # 该 PVC 目录树最大允许 5000 万文件
    arcio.io/flash-quota: "2Ti"           # 显式指定 2TiB 全闪热驻留水位
    arcio.io/meta-iops: "10000"           # 目录级元数据 OPS 上限（支持在线 kubectl annotate 热修改秒级生效）
    arcio.io/data-bw: "2048Mi"            # 目录级数据读写带宽上限（不填则自动启用 FUSE Passthrough 极速直通）
    arcio.io/data-iops: "30000"
    arcio.io/warmup-paths: "/train_v2"    # 可选：调度前跨节点并发预热回全闪的冷数据集子路径
    arcio.io/pin-paths: "/base_weights"   # 可选：永久钉住在全闪层免疫水位淘汰的核心路径
    arcio.io/worm-retention: "720h"       # 可选：开启目录级 WORM 防篡改锁定保护期
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: arcio-hybrid-rwx
  resources:
    requests:
      storage: 20Ti                       # 自动映射为目录 max_logical_bytes = 20TiB (全闪 + S3 总和)
```

#### （3）Kubernetes 标准 `VolumeSnapshot` 与零拷贝可写克隆（`< 1ms` 完成十亿文件快照与分支）
对接 K8s `snapshot.storage.k8s.io/v1` 标准接口及 `PVC dataSource` 克隆规范：
* 创建 `VolumeSnapshot` 时：CSI Controller 直接递增对应 PVC 目录的 `user.arc.epoch` 世代号（或创建块存储 CoW 快照），**耗时 `< 1ms`**。
* 从 `VolumeSnapshot` 或源 PVC 克隆新可写 PVC 时：新目录打上 `user.arc.clone_src = "<src_policy>:<epoch>"`，未修改文件零拷贝共享直读源热块或冷 S3 `.tar` 区间，写入/删除时按需在本地执行 CoW 分裂与 Whiteout 墓碑，供多组 AI 实验毫秒级拉出独立可写分支而不翻倍消耗全闪空间。

### 2.3 DaemonSet 零中断滚动热升级与容器内免特权自助体验
为确保千节点 GPU 集群长稳运行（详细工程实现见 [extended-features-plan.md](extended-features-plan.md)）：
1. **DaemonSet 滚动升级不断流**：宿主机 `arcd` 升级时通过宿主机 `/run/arcio/handoff.sock`（`SCM_RIGHTS` / `systemd FDSTORE`）将所有存量 `/dev/fuse` 句柄与 `memfd` 状态移交新容器接管（内核 `FUSE Passthrough` 读写全程零中断，元数据停顿 `< 30ms`），块卷默认开启 `UBLK_F_USER_RECOVERY` 自动重发挂起 I/O，**无需驱逐或重启任何业务训练 Pod**。
2. **Pod 内免特权虚拟 `xattr` 自助交互**：业务容器无需访问存储管理网，直接对挂载目录读取 `user.arc.vstat` / `user.arc.vquota` 即可获知文件冷热层级与三元配额余量，或配合 Python `arcio` 数据集插件提前下发批次内存预取提示。
