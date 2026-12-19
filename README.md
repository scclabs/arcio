# ArcIO

**ArcIO**（中文代号：**电弧**）是一款**纯 Kubernetes 原生、零外部数据库（Zero-DB / Zero-etcd）的高性能混闪文件系统 CSI 驱动（`csi.arcio.io`）**。

当 Kubernetes 集群已经拥有**全闪共享文件系统 CSI**（如 CephFS、GPFS / Spectrum Scale、VastData、企业级全闪 NAS 等支持 `ReadWriteMany` 的存储类）和**对象存储（S3 兼容）**时，ArcIO 将两者无缝组合为一个统一的混闪文件存储池，按 **PVC 粒度**提供三元容量配额（Quota）、动态读写与元数据限流（QoS）、透明冷热分层、双层防误删回收站及实时监控，旨在成为 **JuiceFS 开源版**在 K8s 智算与云原生场景下的极简、高性能替代方案。

---

## 为什么用 ArcIO 取代 JuiceFS 开源版？

| 维度 | JuiceFS 开源版 (K8s CSI) | ArcIO (`csi.arcio.io`) |
| :--- | :--- | :--- |
| **元数据架构** | **必须额外部署高可用 Redis / TiKV / PostgreSQL**<br/>（DB 抖动或 OOM 导致全集群挂载断流；亿级小文件下 DB 内存与运维负担极重） | **0 外部数据库（Zero-DB）**<br/>直接将现有全闪 CSI 创建的共享 RWX PVC 作为元数据底座与热数据层 |
| **热数据读写性能** | 所有数据（不论冷热）均需在客户端切分为 `4MiB` 块上传 S3；高频随机改写产生大量碎片，强依赖后台 Compaction | **100% 活跃热文件原样落在全闪盘**；未限速且配额余量充足时**读写双开 Linux `FUSE Passthrough` 内核直通**（叠加 Linux 6.12+ `fuse-over-io-uring` 无锁元数据队列），逼近 98%+ 裸盘极限，热写入在 S3 侧 **0 请求、0 碎片** |
| **冷数据格式与逃生** | S3 桶内为私有切片格式；一旦外部元数据 DB 损坏丢失，S3 数据完全无法拼回 | 按 PVC 隔离存放**标准未压缩 `64MiB .tar` 包（或大文件本体）**；极端灾难下直接用标准 `ls` 与 `tar -xf` 即可 100% 无损恢复 |
| **节点资源开销** | Mount Pod 模式下**每节点每 PVC 独立进程**，单节点挂载数十个 PVC 动辄消耗十余 GB 内存 | **每节点唯一 1 个 `arcio-node` 进程**多路复用本机全部 PVC 会话，基线常驻内存 **`< 32 MiB`**，配合 `maxSurge: 1` 实现零断流热升级 |
| **PVC 配额与 QoS** | 开源版缺少全闪/对象双层水位配额与细粒度多维 QoS 限流 | **原生 PVC 粒度**：三元 Quota（总逻辑容量 + 全闪热水位 + Inode 数，容器内 `df -h / df -i` 原生可见）+ 在线秒级热更 Meta/Data QoS |

---

## 总体架构概览

管理员无需在宿主机手工配置 `/etc/fstab`。安装 ArcIO 时指定集群现有的**全闪 RWX StorageClass** 与 **S3 Bucket 凭证**，ArcIO 自动在 `arcio-system` 命名空间申请底层共享全闪底座 PVC（挂载于控制器与节点 DaemonSet 私有命名空间 `/mnt/flash`），对外按业务 PVC 切分隔离目录并结合 S3 提供无限冷容量扩展：

```mermaid
flowchart TB
    subgraph BizNS["业务 Namespace (AI 训练 / 应用团队)"]
        POD1["业务 Pod A (挂载 PVC-1)<br/>df -h/-i 可见配额 · cat /.arc_stats 自查 · 自助 /.trash"]
        POD2["业务 Pod B (挂载 PVC-2)<br/>独立 Quota 账本 · 动态 QoS · cp --reflink 秒级零拷贝克隆"]
    end

    subgraph ArcNS["arcio-system Namespace (单一轻量二进制 arcd)"]
        CTRL["arcio-controller (Deployment, K8s Lease 选主)<br/>CSI 置备/扩容 · 满额内存 gRPC 预支 · 指派单卷冷化责任节点<br/>每 2s 汇总全局 PVC 用量 · 调度回收站清理与 S3 GC"]
        NODE["arcio-node (DaemonSet, 单节点单进程内存小于 32 MiB)<br/>按需 Watch 本机 PVC 配置 · 热/冷舱壁隔离 · fuse-over-io-uring<br/>读写双直通三态 I/O 引擎 · L1/L2 冷包预取 · FD 移交热升级"]
    end

    subgraph Infra["K8s 集群现有基础设施 (零新增数据库 / 零新增硬件)"]
        FLASH["现有全闪文件系统 CSI<br/>(自动挂载共享 RWX 底座 PVC 至 /mnt/flash)<br/>承载：100% 目录树 Inode · 活跃热文件 · 无锁协同文件"]
        S3["现有 S3 兼容对象存储<br/>(s3://bucket/volumes/{vol_id}/...)<br/>承载：同目录 64MiB .tar 冷小文件包 · 冷大文件 · 回收站归档"]
    end

    POD1 & POD2 <==>|"本机 FUSE 直挂 (热读写 Passthrough 内核直通)"| NODE
    CTRL <-.->|"通过 /mnt/flash/.arc_ctrl 无锁协同"| NODE
    CTRL & NODE <==>|"标准 POSIX 读写"| FLASH
    NODE -.->|"后台异步打包下沉 / 冷读流式 Range GET"| S3
```

---

## 核心特性一览

* **平滑迁移、可读目录与公共模型共享**：
  * **旧 JuiceFS 冷热分流直迁（`arcctl migrate`）**：迁移时活跃热文件直写全闪、历史冷文件流式打包直传 S3 并在全闪仅落 `0` 字节存根，可将 **200 TiB 存量 JuiceFS 数据一次性平滑装入 30 TiB 全闪池**而不撑爆闪存；
  * **外部 S3 数据湖秒级导入（`arcctl import-s3`）与存量目录原位纳管**：支持 10 秒零搬运挂载百 TB 存量 S3 桶为只读缓存加速目录，或通过 Static PV / `subPath` 原位纳管存量全闪目录与跨 Namespace 共享公共底座大模型权重（支持 `pathPattern` 可读底层目录命名与 `fsGroupPolicy: File` 秒级启动）。
* **PVC 级三元配额（Quota）**：每个 PVC 独立管控 **总逻辑容量**（全闪 + S3 总和，直接对齐 PVC `requests.storage` 并支持在线扩容）、**全闪热驻留水位**（超水位不中断写入，自动触发后台冷化卸载至 S3）与 **最大 Inode 数**，业务容器内执行 `df -h` 与 `df -i` 直接可见。
* **PVC 级动态服务质量（QoS）**：支持通过 StorageClass 默认参数或 PVC Annotation 在线秒级热调整 `meta-iops`（抑制异常 `find / ls` 扫盘）、`read-bw`、`write-bw` 与 `data-iops`。
* **逼近裸盘极限的三态 I/O 与 `io_uring` 加速**：
  * **热读写双直通**：未设对应方向限速且剩余逻辑配额充足（如 `> 4GiB` 安全窗口）的热文件，**读写均自动激活 Linux `FUSE Passthrough` 内核直通**（可写直通句柄通过后台 `200ms` 轻量 `fstat()` 采样与 `close` 结算同步配额），大块读写、4KB 随机写与 `mmap` 均达 **98%+ 原生全闪性能**；
  * **临近满额与限流精准代理**：当 PVC 配置了带宽/IOPS QoS 或剩余配额进入 `< 4GiB`（或 `>= 95%`）收紧窗口时，自动切换至 FUSE 页缓存 + `splice()` 管道转发（完整兼容 PyTorch `safetensors` 等 `mmap` 场景），实现字节级精确配额拦截与令牌桶整形；
  * **`fuse-over-io-uring` 与零冗余元数据快路径**：Linux 6.12+ 自动启用 Per-CPU `io_uring` 无锁共享内存队列；利用底层 `st_size > 0` 短路跳过 99% 的 `getxattr` RPC，底层底座强制 `noatime` 配合内存时间轮布隆过滤器消除读触发的全闪元数据写风暴，并启用 `FOPEN_NOFLUSH`（零阻塞 `close`）、`FUSE_COPY_FILE_RANGE` 服务端零网卡拷贝及 RWO/Pin 目录自适应长效 Dcache TTL；
  * **冷读零刷盘 + L1 内存预取 / 可选 L2 本地 NVMe 不可变缓存**：读取 S3 冷大文件采用多 IP 条带化并发 `Range GET` 直返（不回写污染共享全闪）；同一目录连续读取 `>= 2` 个冷小文件自动整包拉取 `64MiB .tar` 至本机 L1 弹性内存池（空闲通过 `MADV_DONTNEED` 归还内存），并支持利用 GPU 节点本地闲置 NVMe 作为零一致性开销的 **L2 不可变冷包环形缓存**，多 Epoch 冷数据训练直享本机 PCIe 极速。
* **双层零闪存负担回收站（防垃圾撑爆配额）**：
  * **文件级 `/.trash`**：容器内 `rm / rmdir` 自动 `O(1)` 原子重命名至挂载点 `/.trash/YYYY-MM-DD-HH/`（自动过滤 `< 5m` 短命文件与 `*.tmp / *.lock` 临时垃圾；当正常写入逼近配额满额时**自动按 FIFO 淘汰旧垃圾腾出空间**，绝不卡死在线训练），用户可在容器内直接 `mv` 秒级自助恢复；
  * **整卷级 `.vol_trash`**：误执行 `kubectl delete pvc` 时整卷软删除保留 N 天，支持一键恢复；进入两级回收站的数据在 **10 分钟内高优打包下沉至 S3 并释放全闪块**。
* **零拷贝克隆、预热钉住与自查排障（看齐 JuiceFS 招牌体验）**：
  * **秒级零拷贝克隆（`cp -r --reflink=auto`）**：热文件下推底层 Reflink/服务端拷贝，冷存根仅复制空壳 Inode 并累加 S3 包引用计数，百 TB 数据集秒级拉出独立可写实验分支；
  * **阻塞式预热与热钉住（`warmup` & `pin`）**：支持在无 GPU `initContainer` 中触发并发预热并轮询就绪后再启动 GPU 主容器，支持核心权重/索引目录永驻全闪；
  * **免工具 `cat /.arc_stats` 与慢请求抓包 `arcctl trace`**：精简容器内无需安装 `getfattr`，直接 `cat /.arc_stats` 即可查看配额、各层缓存命中率及**累计被 QoS 限流时长**；运维可按需开启 `arcctl trace` 实时抓取慢请求明细。
* **单进程热/冷舱壁隔离、零断流热升级与崩溃自愈**：本地全闪热路径与远端 S3 冷路径严格隔离（S3 抖动对热读写 0 影响）；正常升级走 K8s DaemonSet `maxSurge: 1` + `SCM_RIGHTS` 句柄移交（**0 断流**），极端 OOM `SIGKILL` 崩溃重启后自动重挂修复死挂载点。

---

## 快速上手预览

### 1. 部署 ArcIO（对接现有全闪 StorageClass 与 S3）

```bash
kubectl create namespace arcio-system

# 1. 创建 S3 凭证 Secret（如使用自定义 CA，可额外附带 --from-file=ca.crt=... 并设置 s3.caCertSecretKey=ca.crt）
kubectl create secret generic arcio-s3-creds -n arcio-system \
  --from-literal=endpoint="https://s3.internal.corp" \
  --from-literal=bucket="arcio-hybrid-cold" \
  --from-literal=prefix="arcio/" \
  --from-literal=region="us-east-1" \
  --from-literal=access-key="<ACCESS_KEY>" \
  --from-literal=secret-key="<SECRET_KEY>"

# 2. 使用 Helm 安装 ArcIO（如需复用已有全闪底座 PVC，可传 --set backingPool.existingClaim=<pvc-name>）
helm install arcio ./charts/arcio -n arcio-system \
  --set backingPool.storageClass="cephfs-all-flash-rwx" \
  --set backingPool.size="50Ti" \
  --set s3.secretName="arcio-s3-creds" \
  --set node.nvmeL2CacheDir="/var/lib/arcio/nvme-cache"   # 可选：启用宿主机闲置本地 NVMe 缓存不可变 S3 冷包
```

### 2. 创建混闪 StorageClass 与业务 PVC

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: arcio-hybrid
provisioner: csi.arcio.io
allowVolumeExpansion: true
reclaimPolicy: Delete               # 删除 PVC 时自动转入 .vol_trash 软删保护
parameters:
  pathPattern: "${.PVC.namespace}-${.PVC.name}-${.PV.name}" # 底层全闪可读目录命名模板
  flashRatio: "0.20"                # 默认分配 PVC 请求容量的 20% 作为全闪热驻留水位
  coolAfter: "72h"                  # 静置超 72h 或超出全闪水位时自动打包下沉 S3
  pinMaxFileSize: "16Ki"            # < 16KiB 的元数据/索引小文件默认永驻全闪
  trashDays: "7"                    # 容器内 /.trash 文件回收站保留天数
  trashMinAge: "5m"                 # 存活不足 5m 或 *.tmp/*.lock 临时文件删除时直接释放不进回收站
  volTrashDays: "7"                 # PVC 删除后整卷回收站保留天数
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: llm-corpus-pvc
  namespace: team-ai
  annotations:
    arcio.io/flash-quota: "2Ti"         # 可选：显式指定该 PVC 的全闪热驻留水位
    arcio.io/max-inodes: "50000000"     # 最大 5000 万 Inode（容器内 df -i 可见）
    arcio.io/meta-iops: "10000"         # 元数据 OPS 上限（支持在线 kubectl annotate 秒级热更）
    arcio.io/read-bw: "4Gi"             # 读带宽上限（不配置则热读默认走 FUSE Passthrough）
    arcio.io/write-bw: "1Gi"            # 写带宽上限（不配置且配额余量充足时热写亦走 FUSE Passthrough）
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: arcio-hybrid
  resources:
    requests:
      storage: 20Ti                     # 总逻辑配额 20TiB（全闪 + S3，容器内 df -h 可见）
```

### 3. 容器内自助交互与集群运维（`arcctl`）

```bash
# 【业务容器内】原生查看配额、零依赖 cat 查看分层命中率与限流面板、或从 /.trash 秒级恢复误删文件
df -h /mnt/data && df -i /mnt/data
cat /mnt/data/.arc_stats
mv /mnt/data/.trash/2026-12-18-14/u_0/step_8000.pt.<uuid8> /mnt/data/checkpoints/step_8000.pt

# 【业务容器内】秒级零拷贝克隆百 TB 冷热混合数据集分支，或标记核心目录永驻全闪
cp -r --reflink=auto /mnt/data/base_dataset /mnt/data/exp_branch_v2
setfattr -n user.arc.pin -v "1" /mnt/data/tokenizer/

# 【平滑迁移与导入】将 200TiB 旧 JuiceFS 冷热分流迁入小容量全闪池，或 10 秒零搬运挂载外部存量 S3 桶
# （在已挂载 /mnt/flash 的 arcio-controller / arcio-node 容器中执行，并配置 ARCIO_S3_* 环境变量）
arcctl migrate --cold-older-than 7d /mnt/old-juicefs team-ai-llm-corpus-pvc-pvc-8f91a2c0
arcctl import-s3 corp-datalake openwebtext team-ai-llm-corpus-pvc-pvc-8f91a2c0 --target-subpath openwebtext

# 【运维排障与兜底】实时抓取 >10ms 慢 I/O 请求、训练前并发预热、整卷恢复误删 PVC 或在线校准配额
arcctl trace --vol-id team-ai-llm-corpus-pvc-pvc-8f91a2c0 --slow-ms 10
arcctl warmup --vol-id team-ai-llm-corpus-pvc-pvc-8f91a2c0 --subpath train_v2 --to-flash true
arcctl pvc-restore --vol-id team-ai-llm-corpus-pvc-pvc-8f91a2c0 --new-vol-id team-ai-llm-corpus-recovered
arcctl quota-reconcile --vol-id team-ai-llm-corpus-pvc-pvc-8f91a2c0
```

---

## 实测性能对比（纯 GPFS vs ArcIO 热/冷层 vs JuiceFS CE `v1.3.1`）

在双 GPU 节点（Linux `5.15.0-94-generic`，尚未启用 6.9+ `FUSE_PASSTHROUGH`）上，通过**跨节点写读分离（消除单节点页缓存偏差）**与**穿透 `2GiB` 写缓冲的 `6~8GiB` 持续写**，对 **纯 GPFS**、**ArcIO (`v0.1.0-rc9 ~ rc11` 热层 / S3 冷层)** 与 **JuiceFS CE `v1.3.1`（PostgreSQL 元数据引擎，默认 `cache=0` / 3.84TB NVMe SSD `100GiB` + `open-cache=1` 对齐页缓存）** 进行 I/O 与元数据全维度公平评测（完整 `[F1]`–`[F7]` 含 P99 尾延迟、单节点 14 项压测、优化架构与复现脚本详见 [docs/benchmarks.md](docs/benchmarks.md)）：

### 数据 I/O 对比（`[F1]`–`[F6]`）

| 公平测试场景 | 纯 GPFS | ArcIO (`v0.1.0-rc9` Hot) | ArcIO (Cold S3) | JuiceFS (`cache=0`) | JuiceFS + NVMe + `open-cache=1` |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`[F1]` 6 GiB 穿透缓冲单流写** (`bs=1M`, fsync) | 2,167 MiB/s | **499~531 MiB/s** *(p99 2.5ms)* | — | 265 MiB/s *(p99 5.5ms)* | 251 MiB/s *(p99 6.0ms)* |
| **`[F2]` 8 GiB 穿透缓冲 8 路并发写** (`bs=128K`, fsync) | 5,372 MiB/s | **3,056 MiB/s** *(p99 0.72ms 最低)* | — | 1,826 MiB/s | 2,126 MiB/s *(p99 0.90ms)* |
| **`[F3-A]` 跨节点 2 GiB 顺序冷读**（Node B 首读） | 4,634 MiB/s | **3,744 MiB/s** *(1.91s 最快墙钟)* | **2,844~3,513 MiB/s** *(p99 13.3ms, 5.0x 提升)* | 2,154~2,404 MiB/s | 2,829 MiB/s |
| **`[F3-A]` 跨节点 2 GiB 顺序暖读**（Node B 二轮读） | 4,719 MiB/s | **10,667 MiB/s (全场第 1)** | **8,904~9,225 MiB/s** | 9,102~9,267 MiB/s | 9,184 MiB/s |
| **`[F3-B]` 跨节点 4KB 随机冷读**（Node B 首读） | 27,447~35,945 IOPS | **16,448~19,017 IOPS** *(p99 1.43ms)* | — | 778 IOPS *(p99 12.9ms)* | 19,268 IOPS *(p99 2.15ms)* |
| **`[F3-B]` 跨节点 4KB 随机暖读**（Node B 二轮读） | 1.21M IOPS | **4.28M IOPS (全场第 1, 16.7GiB/s)** | — | 3.86M IOPS | 3.91M IOPS |
| **`[F4]` 跨节点 AI 小文件冷读**（2k×64KiB, 16t） | 1,507 /s | 1,255~1,600 /s | **1,294~1,933 /s** *(p99 44.2ms, 99.95% RAM 命中)* | 1,650 /s | 2,138 /s |
| **`[F4]` 跨节点 AI 小文件暖读**（2k×64KiB, 16t） | 5,351 /s | **4,300~4,688 /s** *(p99 10.9ms)* | **4,732~4,764 /s** | 3,721 /s | 4,180 /s |
| **`[F5-A]` 60s 长稳 4KB 随机覆写**（抗碎片衰减） | 49,627 IOPS | **50,354~52,230 IOPS (全场第 1)** | — | 687 IOPS *(p99 14.7ms)* | 980 IOPS *(p99 8.59ms)* |
| **`[F5-B]` 4KB 同步随机写** (`fsync=1`, 4 流) | 750~1,103 IOPS | **674~833 IOPS** | — | 313 IOPS | 312 IOPS |
| **`[7]` 单节点 4KB `O_DIRECT` 异步随机读** (`qd=16`) | 40,161 IOPS | **47,676 IOPS (全场第 1)** | — | 827 IOPS | — |
| **`[F6]` 跨节点 RWX 即时可见** (50×64KiB) | 50/50 · write 9.1ms | **50/50 · write 12.6ms** | — | 50/50 · write 25.5ms | 50/50 · write 26.3ms |
| **16 线程小文件全周期**（4KiB `read` / 64KiB `unlink`） | 3,899 / 2,217 /s | **4,104 (第 1) / 1,089 /s** | — | 1,746 / 61 /s | 3,607 / 59 /s |
| **客户端内存占用 (RSS)** | 内核模块 | **10.6~12.2 MiB 空闲** *(15s 自动归还)* | 同左 | 335~668 MiB *(每 PVC)* | 378~1,267 MiB *(每 PVC)* |

### 元数据性能对比（`[F7]`，16 线程跨节点冷/暖分离，RWX 默认 1s TTL 对齐）

| 元数据公平测试场景 | 纯 GPFS | ArcIO (`v0.1.0-rc11` Hot) | ArcIO (Cold S3 存根) | JuiceFS (PG) |
| :--- | ---: | ---: | ---: | ---: |
| **`[F7-A]` 16 目录分片并发写** (`mkdir` / 0B `create` / `rename` / 0B `unlink` / `rmdir`) | 3.7k / 4.7k / 12.7k / 4.4k / 4.7k /s | **3.5k / 5.3k (第 1) / 17.1k (第 1) / 3.8k / 5.2k (第 1) /s** | — | 2.0k / 3.0k / 2.2k / 2.6k / 1.8k /s |
| **`[F7-A]` 单目录 16 线程高竞争写** (0B `create` / `rename` / `unlink`) | 1,459 / 2,027 / 2,110 /s | **750 / 698 / 988 /s** *(13.2x~18.6x JuiceFS)* | — | 57 / 49 / 53 /s *(p99 369~396ms)* |
| **`[F7-B]` 跨节点 `stat`（冷首查 / 暖缓存）** (`4k×20KiB`, 16t) | 2,731 / 34,823 /s | 1,982~2,303 / **49,676~58,038 /s** | **2,235~2,437 / 68,293 (第 1) /s** | **7,393~11,836** / 60,806~62,670 /s |
| **`[F7-C]` 跨节点 16 目录遍历（冷 / 暖）** (`4k` `scandir+stat`) | 1,904~2,406 / 56,765 ent/s | 1,964~2,541 / **65,979 (第 1) ent/s** | **2,388~2,730** / 13,780 ent/s | **32,295~34,669** / 41,779 ent/s |
| **`[F7-C]` 单大目录 `ls -la`（冷 / 暖）** (`2k` 文件单线程) | 2,150~2,277 / 89k~130k ent/s | 2,083~2,165 / **176k~193k (第 1) ent/s** | **2,000~2,224 / 179k~181k ent/s** | **9,934~11,709** / 11.7k~12.6k ent/s |
| **`[F7-D]` 负查找 `ENOENT`（冷 / 暖）** (`4k` 缺失路径, 16t) | 12,571 / 26,898 miss/s | **12,257 (`p99 6.1ms`) / 61,497 (第 1) miss/s** | — | 6,982 / 17,519 miss/s |

> 公平口径下可见：**① 数据 I/O**：在 60s 长稳 4KB 随机覆盖写（`52,230 IOPS`，超越纯 GPFS 裸盘、领先 JuiceFS+NVMe 53 倍）、跨节点大文件暖顺序读（`10,667 MiB/s`）、跨节点 4KB 暖随机读（`4.28M IOPS / 16.7 GiB/s`）、单节点 4KB `O_DIRECT` 随机读（`47,676 IOPS`）与 4KiB 小文件并发读（`4,104/s`）上全面夺得全场第一；8GiB 8 路并发写（`3,056 MiB/s`，反超 JuiceFS+NVMe 44%，`p99 0.72ms` 全场最低）与 S3 冷大文件跨节点真冷读（`2,844~3,513 MiB/s`，达裸 Ceph RGW 极限 95.7%，全面反超 JuiceFS/JuiceFS+NVMe）表现卓越。**② 元数据（Zero-DB vs PostgreSQL）**：16 目录分片并发下 `create_0B` (`5,338/s`)、`rename` (`17,135/s`)、`rmdir` (`5,195/s`) 三项超越纯 GPFS；单目录高竞争写领先 JuiceFS (PG) **13.2x~18.6x**（p99 低 11x~20x）；S3 冷化掏空后的 0B 存根冷 `stat` 与冷 `ls -la` 几乎 100% 追平热层与纯 GPFS，暖单大目录 `ls -la`（`176k~193k ent/s`）领先 JuiceFS 15 倍、暖 `ENOENT` 负查找（`61.5k miss/s`）领先纯 GPFS 2.3 倍、领先 JuiceFS 3.5 倍（注：跨节点首次冷 `stat`/`readdir` 中 JuiceFS (PG) 受益于 SQL 中心查询无 GPFS 跨节点写令牌回收，首查吞吐占优，完整差异分析见 [docs/benchmarks.md](docs/benchmarks.md)）。**③ 资源占用**：单节点单进程复用全部 PVC，压测后空闲 RSS 自动回落至 `11.6~12.2 MiB`（`AnonHugePages=0`）。

---

## 设计文档索引

| 文档 | 内容摘要 |
| :--- | :--- |
| [docs/architecture.md](docs/architecture.md) | **核心混闪引擎设计**：全闪 Backing PVC 布局、`st_size > 0` 零 `getxattr` 短路、三态 FUSE I/O 通路（读写双开 `Passthrough` / `splice` 代理 / L1 内存 + 可选 L2 本地 NVMe + 条带化 S3 冷读）、`fuse-over-io-uring`、`noatime` 时间轮布隆冷化、引用日志折叠 GC 与星型 `O_DIRECT` 槽位协议 |
| [docs/csi-governance-and-operations.md](docs/csi-governance-and-operations.md) | **CSI 治理、迁移与运维设计**：CSI 生命周期与 `pathPattern`、JuiceFS 冷热分流迁移 `migrate` 与 `import-s3`、PVC 三元 Quota & 动态 QoS、双层回收站（自动 FIFO 腾退）、零拷贝克隆 `clone`、`/.arc_stats` 自查与 `trace` 慢请求诊断、热升级与崩溃重挂自愈、Prometheus 指标与 3 阶段路线图 |
| [docs/benchmarks.md](docs/benchmarks.md) | **性能基准与兼容验证报告**：跨节点 7 大公平基准（`[F1]`–`[F6]` 数据 I/O + `[F7]` 并发写/冷暖 `stat`/目录遍历/冷存根/负查找元数据全维度对比，纯 GPFS / ArcIO 热层与 S3 冷层 / JuiceFS）、P99 尾延迟、60s 长稳抗碎片衰减、跨节点 RWX 可见性、内存占用与 POSIX (`pjdfstest` 5,407/5,407) 验证报告 |

---

## License

Apache License 2.0，详见 [LICENSE](LICENSE)。
