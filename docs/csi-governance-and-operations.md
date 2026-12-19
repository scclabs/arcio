# Kubernetes CSI 治理、双层回收站与生产运维设计

本文档定义 **ArcIO** 在 Kubernetes 集群内的 CSI 组件协作拓扑、按 PVC 粒度的三元配额（Quota）与在线动态限流（QoS）算法、双层零闪存负担回收站、数据集预热与钉住、DaemonSet 零断流滚动升级机制、Prometheus 监控指标体系及研发路线图。

---

## 1. Kubernetes CSI 部署与卷生命周期架构

ArcIO 编译为单一轻量 Rust 二进制 `arcd`（辅以运维工具 `arcctl`），在 `arcio-system` 命名空间内以两种角色运行，两者均通过标准 Kubernetes Volume 挂载集群现有全闪 CSI 提供的共享 `ReadWriteMany` 底座 PVC 至容器内私有路径 `/mnt/flash`：

### 1.1 核心组件职责

1. **`arcio-controller`（Deployment，1\~2 副本，原生 K8s `Lease` 选主，零底层文件锁依赖）**：
   * 集成标准 `csi-provisioner` 与 `csi-resizer` Sidecar，处理 `CreateVolume`、`DeleteVolume` 与 `ControllerExpandVolume`；
   * 每 `2 秒` 读取各节点 `node_*.slot` 生成全局用量快照 `cluster_summary.bin`，并为每个挂载中的 RWX PVC 指派**唯一冷化责任节点（Single Tiering Owner）**；
   * 提供轻量内存 gRPC 额度批领接口（`AllocateQuotaSlice`），供使用率进入 `>= 95%` 最后收紧阶段的 RWX 节点毫秒级申请小块配额（彻底取代易卡死的跨机 NAS `fcntl` 文件锁）；
   * 统一调度到期回收站清理（Reaper）、`.vol_trash` 生命周期与后端 S3 冷对象引用日志折叠回收（GC）。
2. **`arcio-node`（DaemonSet，计算节点每机单进程）**：
   * 集成 `csi-node-driver-registrar`；配套 `CSIDriver` 对象显式配置 **`fsGroupPolicy: File`**（仅在挂载根目录属组不匹配时调整权限，**彻底避免 Kubelet 在启动 Pod 时对千万文件递归 `chown` 导致 `ContainerCreating` 卡死十余分钟**）；
   * **以 K8s API 为唯一动态配置真值源**：`arcio-node` 每 4 秒按需拉取本机已挂载 PVC 的容量与 QoS 注解变更（并在 `NodeExpandVolume` 时即时生效，无需在 `/mnt/flash` 维护与轮询任何动态配置 JSON 文件）；底层共享全闪底座建议配置 **`noatime`** 挂载选项（可选挂载宿主机本地临时 NVMe 目录作为不可变冷包 L2 只读缓存）；
   * **`NodeStageVolume` & `NodePublishVolume`（同节点多 Pod 共享单 FUSE 实例）**：每节点每活跃 `vol_id` 仅建立 **唯一 1 个 FUSE 挂载会话**（`openat2(RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS)` 锁死边界并拦截设备 `mknod`），再 Bind-Mount 至各业务 Pod——同机 20 个 Pod 共享同一 RWX 数据集时仍仅占 1 个会话并共享 L1 内存 / L2 NVMe 缓存。

### 1.2 StorageClass 与 PVC 参数规范

#### StorageClass 参数表

| 参数名 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `pathPattern` | `"${.PVC.namespace}-${.PVC.name}-${.PV.name}"` | `CreateVolume` 时直接渲染为 CSI `volume_id`（`volumeHandle`）与底层 `/mnt/flash/volumes/<vol_id>` 目录名，实现全闪目录、S3 前缀与 K8s PV 1:1 零查表可读对齐 |
| `flashRatio` | `"0.20"` | 默认分配给该 PVC 的全闪物理热驻留水位比例（例如申请 `10Ti` PVC 默认分配 `2Ti` 全闪热水位） |
| `coolAfter` | `"72h"` | 文件未访问超过该时长后允许后台打包卸载至 S3（设为 `"disabled"` 时可作为纯全闪 Quota/QoS CSI 运行） |
| `pinMaxFileSize` | `"16Ki"` | 小于该阈值的微型元数据/配置/索引文件默认永驻全闪不下沉，保障目录扫描与随机点查零冷读抖动 |
| `trashDays` | `"7"` | 业务 Pod 内 `/.trash` 文件回收站保留天数（设为 `"0"` 关闭文件级软删） |
| `trashMinAge` | `"5m"` | 短命临时文件过滤阈值（上限 `24h`）：存活不足该阈值（或匹配 `*.tmp / *.lock`）的临时文件删除时直接物理释放，防止训练/编译中间垃圾塞满回收站 |
| `volTrashDays` | `"7"` | 删除 PVC 后整卷移入 `.vol_trash` 保留天数（防误删 PVC 导致生产事故） |
| `countTrashInQuota` | `"true"` | `/.trash` 文件计入逻辑配额，但当正常写入触及配额上限前会**自动按 FIFO 优先淘汰旧垃圾腾出空间**，绝不阻塞在线业务 |
| `defaultMaxInodes` | `"20000000"` | 单 PVC 默认最大文件与目录 Inode 上限 |
| `metaIops` | `"0"` | StorageClass 级默认元数据 OPS 上限（`0` 表示不限制） |
| `readBw` | `"0"` | StorageClass 级默认读带宽上限（支持 K8s 容量单位，如 `4Gi`） |
| `writeBw` | `"0"` | StorageClass 级默认写带宽上限（支持 K8s 容量单位，如 `1Gi`） |
| `dataIops` | `"0"` | StorageClass 级默认数据读写总 IOPS 上限（`0` 表示不限制） |
| `ioProfile` | `"default"` | I/O 策略档位：`default`（自动对 `O_WRONLY` 开启 FUSE `FOPEN_DIRECT_IO` 并完整保留 `O_RDWR` `mmap` 兼容）；`stream-direct`（对 `O_RDWR` 流式读写亦启用 `FOPEN_DIRECT_IO`，适合高吞吐 Checkpoint 卷） |
| `writebackCache` | `"false"` | 是否按卷开启内核 `FUSE_WRITEBACK_CACHE`（仅在挂载生效，需避免与原生 `O_DIRECT` 混用） |

#### PVC 在线动态注解（支持运行中 `kubectl annotate` 热更新，4 秒内收敛；按安全最小权限原则仅允许向 StorageClass 基线之下收紧，不允许租户借注解突破集群配额或关闭限流）

| PVC Annotation 键名 | 示例值 | 说明 |
| :--- | :---: | :--- |
| `arcio.io/flash-quota` | `"2Ti"` | 在不超过 StorageClass `flashRatio` 对应上限的前提下收紧该 PVC 的全闪热驻留水位 |
| `arcio.io/max-inodes` | `"10000000"` | 在不超过 StorageClass `defaultMaxInodes` 的前提下收紧该 PVC 的最大 Inode 上限 |
| `arcio.io/meta-iops` | `"10000"` | 该 PVC 的元数据操作 OPS 上限（如 StorageClass 已设上限，则取两者更严值） |
| `arcio.io/read-bw` | `"4Gi"` | 该 PVC 的每秒最大读取带宽（未设置且未设 `data-iops` 时，热文件只读自动启用 `FUSE Passthrough`） |
| `arcio.io/write-bw` | `"1Gi"` | 该 PVC 的每秒最大写入带宽（未设置、未设 `data-iops` 且配额余量充足时，热文件写入亦自动启用 `FUSE Passthrough`） |
| `arcio.io/data-iops` | `"30000"` | 该 PVC 的数据读写总 IOPS 上限 |
| `arcio.io/cool-after` | `"24h"` | 在不弱化 StorageClass `coolAfter` 的前提下收紧冷化时长（若 SC 关闭冷化，租户可通过该注解按需开启） |
| `arcio.io/trash-days` | `"3"` | 在不超过 StorageClass `trashDays` 的前提下缩短文件级回收站保留天数（设为 `"0"` 关闭） |
| `arcio.io/trash-min-age` | `"30s"` | 调整该 PVC 的短命临时文件过滤阈值（上限钳制为 `24h`） |
| `arcio.io/warmup-paths` | `"train,val"` | Pod 挂载就绪时自动触发后台异步并发预热的子目录相对路径列表 |
| `arcio.io/io-profile` | `"stream-direct"` | 在线热切换该 PVC 的 FUSE I/O 档位（`default` \| `stream-direct`）；`stream-direct` 对 `O_RDWR` 流式读写启用 `FOPEN_DIRECT_IO`（注意 Linux 5.15 下该档位不支持 `mmap(MAP_SHARED)`） |
| `arcio.io/writeback-cache` | `"true"` | 按卷声明挂载时开启内核 `FUSE_WRITEBACK_CACHE`（默认 `false`） |

### 1.3 平滑迁移与跨团队共享套件（取代 JuiceFS 割接利器）

1. **从旧 JuiceFS “冷热分流直迁”（`arcctl migrate` —— 防写爆小容量全闪池）**：
   * 当需要将存量 **200 TiB** 的旧 JuiceFS PVC 迁入仅有 **30 TiB** 全闪底座的新 ArcIO 池时，普通 `rsync` 会因来不及后台冷化而瞬间写爆全闪盘。
   * 执行 `arcctl migrate --cold-older-than 7d <old_jfs_mount> <vol_id>`：近 7 天活跃热文件直写全闪层；**超过 7 天的历史冷文件在迁移内存流中直接打包为 `64MiB .tar` 直传 S3，在全闪层直接落地为 `0` 字节冷存根**，一次性将数百 TB 存量数据平滑装入小容量全闪底座。
2. **存量外部 S3 数据湖秒级只读挂载（`arcctl import-s3`）**：
   * 针对已存放在企业 S3 数据湖中的公开语料或数据集，执行 `arcctl import-s3 <src_bucket> <src_prefix> <vol_id> --target-subpath dataset` 即可并发拉取对象列表，在全闪快速生成 `0` 字节只读 `ext://s3://...` 空壳存根（外部引用不受本地 GC 删除，确保原桶绝对安全）——**零数据搬运 10 秒挂载百 TB 存量 S3 桶**，读取时自动享受 ArcIO 的 L1 内存 + L2 本地 NVMe 缓存加速。
3. **存量全闪目录零拷贝原位纳管 & 公共大模型库多 Namespace 共享（Static PV / `subPath`）**：
   * **原位升级**：通过 Static PV `volumeHandle` 绑定底层全闪已有目录并执行一次在线 `arcctl quota-reconcile --vol-id <vol_id>`，零搬运秒级加上 Quota/QoS 并渐进卸载历史冷数据；
   * **公共底座权重共享**：平台可将数 TB 开源基础模型（Llama / Qwen / DeepSeek）集中存放在单一公共卷下，通过只读 Static PV `subPath` 分发至数十个团队 Namespace——全集群物理仅占 1 份全闪容量，同节点跨团队 Pod 直接共享同一份内核 Page Cache 与本机预取缓存。

---

## 2. PVC 级三元 Quota 与跨节点精确控制

### 2.1 三维配额语义与容器内原生 `df` 体验

每个 PVC 会话在内存中维护三维原子账本，并通过 `FUSE_STATFS` 原生暴露给业务容器：
1. **总逻辑容量配额（`logical_quota`）**：取自 PVC `status.capacity.storage` / `spec.resources.requests.storage`（执行 K8s 在线扩容修改 PVC `storage` 时，`ControllerExpandVolume` 持久化更新 `.meta.json` 并返回 `node_expansion_required: false`，`csi-resizer` 立即提交 PV/PVC 新容量，无需等待 kubelet 60s 周期，所有 RWX 挂载节点在 4 秒内热更新 FUSE 配额阈值；同时保留 `NodeExpandVolume` 兼容直接调用）。`logical_used = 全闪热文件字节 + S3 冷存根逻辑字节`。写入超限时立即返回 **`-EDQUOT`（Disk quota exceeded）**；容器内执行 `df -h` 直接显示该 PVC 的 `logical_used / logical_quota`。
2. **全闪热驻留配额（`flash_quota`）**：管控该 PVC 在昂贵全闪底座 `/mnt/flash` 上实际占用的物理字节数。**超出 `flash_quota` 时绝不向业务报错**（硬上限由 `logical_quota` 与 `inode_quota` 强制执行），而是立即置位该 PVC 的高水位标志，唤醒后台 `Tiering Worker` 优先将该 PVC 内的温冷文件打包卸载至 S3 并 `ftruncate(0)` 释放全闪块。
3. **最大文件数配额（`inode_quota`）**：在 `create / mkdir / symlink / link` 时原子校验，超限返回 `-EDQUOT`；容器内执行 `df -i` 直接显示该 PVC 的 `inodes_used / inode_quota`。

### 2.2 RWO 零协同与 RWX 满额预支收紧算法

* **`ReadWriteOnce (RWO)` 单节点挂载 PVC**：仅单台宿主机 `arcio-node` 持有写权限，配额 100% 在本机内存通过 `AtomicI64` 精确扣减，**0 跨网同步、0 文件锁开销**。
* **`ReadWriteMany (RWX)` 多节点并发挂载 PVC**：
  * **常规宽松期（全局已用 `< 95%` 且剩余 `> 4 GiB`）**：各节点在本地内存无锁扣减增量（含活跃可写 `FUSE Passthrough` 句柄每 `200ms` + `close` 时的 `fstat` 采样增量），每 `2 秒` 刷写本机 `node_<name>.slot` 并读取 `cluster_summary.bin` 同步其他节点基线，前台热读写直通内核，`0` 锁等待。
  * **临近满额收紧期（全局已用 `>= 95%` 或剩余 `<= 4 GiB`）**：新打开的可写句柄自动退出可写 `Passthrough` 降级为 `splice()` 逐笔严控模式，同时节点向 `arcio-controller` Leader 发起 **`< 1ms` 纯内存 gRPC 额度批领请求（`AllocateQuotaSlice`）**，每次从全局剩余池预支小块额度（如 `64 MiB` 容量与 `1,000` 个 Inode，Controller 重启或切主时直接从最新 `cluster_summary.bin` 恢复水位）——**彻底零底层跨机文件锁依赖**，同时确保数十个 Pod 并发冲刺满额时的全局误差严格收敛在 MB 级以内。
* **在线零停机配额对账（`arcctl quota-reconcile --vol-id <vol_id>`）**：若节点遭遇极端内核崩溃导致未刷槽位的微小统计偏差，执行对账命令即可后台遍历统计该 PVC 真实用量并单调递增 `baseline_epoch` 原子更新 `baseline.slot`，Controller 与节点在下一个 2 秒周期自动无缝对齐，**全程无需暂停任何业务 Pod 读写**。

---

## 3. PVC 级动态 Meta QoS 与 Data QoS

为防止单个业务 PVC 的异常任务（如全盘并发 `find`、失控 Checkpoint 狂写）打爆底层共享全闪存储影响同集群其他团队，ArcIO 为每个 PVC 挂载实例提供无锁异步令牌桶：

1. **Meta QoS 权重与非阻塞平滑整形**：
   * 按元数据操作对底层全闪 MDS 的实际压力赋权：`lookup / getattr / open / access = 1 token`；`create / mkdir / unlink / rename / setattr = 2 tokens`；`readdirplus(K entries) = max(1, K / 32) tokens`。
   * 当某 PVC 突发超出 `meta-iops` 导致令牌透支时，计算所需等待微秒数 `wait_us = deficit / rate`，仅在当前请求的 Rust Tokio 异步协程内执行 `tokio::time::sleep(wait_us).await`——**绝不阻塞底层 OS 工作线程**，同宿主机上其他健康 PVC 的请求继续零延迟并行执行。
2. **Data QoS 全层级统一限流与后台避让**：
   * 无论数据读取命中的是底层全闪热文件、宿主机 `.tar` 内存预取池还是远端 S3 冷对象，均统一经过该 PVC 的 `read-bw / write-bw / data-iops` 令牌桶计量；
   * 后台 `Tiering Worker`（冷化打包与 `warmup` 预热）受独立的节点后台带宽上限控制，且当检测到前台业务 I/O 延迟上升或发生限流时自动降速退避。

---

## 4. 双层回收站、数据集预热与零断流热升级

### 4.1 双层零闪存负担防误删回收站（`/.trash` + `.vol_trash`）

1. **文件级容器内自助回收站（`/.trash` —— 防垃圾撑爆配额双保险）**：
   * 业务 Pod 在正常目录下执行 `unlink` 或 `rmdir` 时：若目标为存活时间 `< trashMinAge`（默认 `5m`）或匹配 `*.tmp / *.lock` 的短命临时文件则直接物理释放（过滤 90% 编译与原子写中间垃圾）；否则自动在同 PVC 底层创建按 UID 隔离的 `0o700` 目录 `.trash/<YYYY-MM-DD-HH>/u_<uid>/` 并执行 `O(1)` 原子 `rename` 为 `<filename>.<uuid8>`（耗时 `< 0.05ms`，**0 数据拷贝**，杜绝跨用户误窥回收站文件）。
   * **满额自动 FIFO 腾退（Trash Auto-Eviction）**：当高频保存/删除百 GB Checkpoint 导致 PVC 逼近 `logical_quota` 满额时，若 `/.trash` 内占用有空间，`arcio-node` 自动按最早删除顺序（FIFO）提前物理清理旧垃圾释放配额，**确保回收站永远不会引发在线训练任务 `-EDQUOT` 报错中断**。
   * **容器内零门槛恢复**：业务容器挂载根目录下直接呈现 `/.trash` 目录，研发人员在 Pod 内直接执行标准 `mv /.trash/... ./` 即可秒级原位恢复（在 `/.trash` 内再次执行 `rm` 则立即物理清除）。
2. **整卷级防误删兜底（`.vol_trash`）**：
   * 当用户在 K8s 误执行 `kubectl delete pvc` 触发 CSI `DeleteVolume` 时，`arcio-controller` 不会立即销毁数据，而是将 `/mnt/flash/volumes/<vol_id>` 原子重命名至 `/mnt/flash/.vol_trash/<vol_id>_<deleted_ts>_<uuid6>`。
   * 在 `volTrashDays`（默认 7 天）保留期内，管理员随时可通过 `arcctl pvc-restore --vol-id <vol_id> [--new-vol-id <new_id>]` 在 1 秒内无损找回整块 PVC 的全部热文件与冷 S3 引用（跨新卷名恢复时 `.meta.json` 自动保留原 `storage_id`，确保冷存根持续可读）。
3. **10 分钟高优下沉 S3**：所有进入 `/.trash` 与 `.vol_trash` 的热文件均由 `Tiering Worker` 标记为最高冷化优先级，静置满 `10 分钟` 即自动打包为 `64MiB .tar` 卸载至 S3 并调用 `ftruncate(0)` 清空全闪物理块，实现**近乎零全闪成本的长周期防误删保护**。

### 4.2 数据集并发预热（`warmup`）、热钉住（`pin`）与秒级零拷贝克隆

* **训练前并发预热与 `initContainer` 阻塞就绪范式**：在大规模分布式训练启动前，支持通过 PVC 注解 `arcio.io/warmup-paths`、`arcctl warmup --vol-id <vol_id> --subpath <dir> --to-flash true` 或在无 GPU 的轻量 `initContainer` 中触发 `setfattr -n user.arc.warmup -v "1" ./dataset` 并轮询 `cat /.arc_stats` 等待 `engine.warmup_progress_pct == 100` 后再拉起昂贵的多卡 GPU 主容器，避免 GPU 空转等待 S3 下载。
* **核心目录热钉住**：对高频随机访问的 Tokenizer、小样本索引或底座模型目录执行 `setfattr -n user.arc.pin -v "1" <dir>`（叠加 StorageClass `pinMaxFileSize: "16Ki"` 自动保护），即可免疫一切水位淘汰永驻全闪。
* **目录/文件秒级零拷贝克隆**：研发人员在容器内直接执行标准 `cp -r --reflink=auto base_dataset exp_branch`，热文件走底层 Reflink/服务端拷贝，冷存根文件仅复制 `0` 字节空壳 Inode 并递增 S3 包引用计数，**百 TB 数据集秒级拉出独立可写实验副本且零 S3 传输**。

### 4.3 DaemonSet 零断流滚动热升级与极端崩溃自动重挂自愈

为彻底解决单宿主机单 `arcio-node` 进程复用架构下的高可用问题，ArcIO 同时提供**计划内升级零断流**与**计划外极端崩溃自愈**双层保障：

```mermaid
sequenceDiagram
    participant K8S as Kubelet (maxUnavailable:0, maxSurge:1)
    participant OLD as 旧版 arcio-node Pod
    participant KERN as Linux Kernel (/dev/fuse & Passthrough)
    participant NEW as 新版 arcio-node Pod

    K8S->>NEW: 1. 在同一节点先拉起新版 Pod (共享宿主机 /run/arcio 目录)
    NEW->>OLD: 2. 连接 /run/arcio/handoff.sock 发起热接管握手
    Note over OLD,KERN: 已激活 FUSE Passthrough 的热文件直通读/写全程在内核运行，0 中断
    OLD->>OLD: 3. 暂停从 /dev/fuse (或 io_uring 队列) 取新请求 (新请求安全暂存内核等待队列)
    OLD->>OLD: 4. 排空用户态在途 I/O 协程 (20ms 内)，将各 PVC 的活跃 Inode 映射表序列化至 memfd
    OLD->>NEW: 5. 通过 Unix Socket SCM_RIGHTS 移交全部 /dev/fuse FD 与状态 memfd，切换 CSI Socket
    NEW->>KERN: 6. 直接恢复消费各 /dev/fuse 队列 (跳过 FUSE_INIT)，向旧 Pod 返回接管成功
    OLD->>K8S: 7. 旧版 Pod 优雅退出 (全程业务容器 0 断流、0 重启，元数据切换停顿 30ms 内)
```

* **极端 `SIGKILL` 死挂载点自动清理（Stale Mount Cleanup）**：万一 `arcio-node` 遭遇宿主机内核 OOM `SIGKILL` 未能走正常句柄移交，导致残留 `ENOTCONN` 死挂载点，新拉起的 `arcio-node` 在启动自检阶段会自动扫描本机失效的 CSI `globalmount` 挂载点并执行 `umount -l` 清理，确保 Kubelet 随后可以干净地重新执行 `NodeStageVolume` / 挂载恢复（原已挂死挂载点的业务 Pod 需重建以重新绑定新挂载点）。

---

## 5. PVC 级可观测性、容器内 `/.arc_stats` 自查与慢请求实时追踪

### 5.1 容器内零依赖自查面板与 `arcctl trace` 在线排障（对标 `juicefs stats / profile`）

* **容器内 `cat /.arc_stats` 免工具透视**：无需在精简训练镜像中安装 `getfattr` 或请求管理员查监控，业务用户在容器内直接 `cat /mnt/data/.arc_stats` 即可查看当前 PVC 的三元配额余量、各存储层（`flash / ram_pack / nvme_l2 / s3`）实时命中率、当前生效的 QoS 限额与**累计被限流等待秒数**、引擎开关（`io_profile` / `wronly_direct_io` / `writeback_cache` / `usrbio_active`），以及后台 `warmup` 实时进度百分比。
* **USRBIO 共享内存高速通道与基准工具（`arcctl bench-usrbio`）**：业务容器内可通过挂载点隐藏虚拟 Socket `<mountpoint>/.arc_usrbio` 接入零 FUSE 共享内存环形队列（`io_uring` 批量提交），并可直接执行 `arcctl bench-usrbio --mount /mnt/data --mode write --size-mb 6144 --bs-kb 1024 --qd 8 --fsync true` 压测验证节点通道吞吐与尾延迟。
* **按需开启的零开销慢请求抓包（`arcctl trace`）**：日常运行时采样开关关闭（`0` 性能开销）；当需要定位训练 DataLoader 卡顿时，在对应节点容器内执行 `arcctl trace --vol-id <vol_id> --slow-ms 10`（或使用 `--query` 只读抓取快照、`--disable` 关闭）即可动态开启内存环形采样，实时输出该 PVC 上耗时超过阈值的慢请求明细。

### 5.2 Prometheus 实时监控指标字典

所有指标均由工作线程无锁累计并通过 2 秒槽位协议汇聚，无需任何目录树扫描。Prometheus 抓取 `arcio-controller:9108/metrics`（全局 PVC 聚合指标）与 `arcio-node:9108/metrics`（单机运行态与缓存指标）即可获得完整视图：

| 指标名称 | 标签维度 (Labels) | 类型 | 监控含义与运维价值 |
| :--- | :--- | :---: | :--- |
| `arcio_controller_is_leader` | *(无)* | Gauge | 当前 Controller 副本是否为有效 Leader（`1` = Leader，`0` = Standby；Leader 与 Standby 均对外暴露一致的 `arcio_pvc_*` 视图） |
| `arcio_pvc_logical_bytes` | `namespace`, `pvc`, `volume_id` | Gauge | PVC 当前总逻辑已用容量（全闪热数据 + S3 冷数据） |
| `arcio_pvc_flash_bytes` | `namespace`, `pvc`, `volume_id` | Gauge | PVC 当前实际占用的**全闪物理容量** |
| `arcio_pvc_s3_bytes` | `namespace`, `pvc`, `volume_id` | Gauge | PVC 已卸载至 **S3 对象存储的冷数据容量**（可直观计算全闪节省率） |
| `arcio_pvc_trash_bytes` | `namespace`, `pvc`, `volume_id` | Gauge | PVC `/.trash` 回收站当前占用的逻辑容量 |
| `arcio_pvc_inodes_used` | `namespace`, `pvc`, `volume_id` | Gauge | PVC 当前已用文件与目录 Inode 总数 |
| `arcio_pvc_quota_limit` | `namespace`, `pvc`, `volume_id`, `kind` (`logical\|flash\|inodes`) | Gauge | PVC 当前生效的三元配额上限，便于配置水位告警 |
| `arcio_pvc_meta_ops_total` | `namespace`, `pvc`, `volume_id` | Counter | PVC 实时元数据操作累计次数 |
| `arcio_pvc_data_bytes_total` | `namespace`, `pvc`, `volume_id`, `rw` (`read\|write`), `tier` (`flash\|ram_pack\|nvme_l2\|s3`) | Counter | **按命中层级拆分**的数据读写流量（直观评估全闪、L1 内存池与 L2 本地 NVMe 缓存命中率） |
| `arcio_pvc_qos_throttled_seconds_total` | `namespace`, `pvc`, `volume_id`, `type` (`meta\|data`) | Counter | **核心排障指标**：该 PVC 因触达 Meta / Data QoS 上限被平滑限流等待的累计秒数 |
| `arcio_node_ram_pack_cache_bytes` | `node` | Gauge | 宿主机当前驻留的 `.tar` L1 弹性内存预取池实际物理字节数 |
| `arcio_node_nvme_l2_cache_bytes` | `node` | Gauge | 宿主机可选本地 NVMe L2 不可变冷对象环形缓存已用字节数 |
| `arcio_node_mounted_volumes` | `node` | Gauge | 当前节点上挂载的 ArcIO PVC 总数 |
| `arcio_node_pvc_logical_bytes` / `flash_bytes` / `s3_bytes` | `node`, `namespace`, `pvc`, `volume_id` | Gauge | 单节点视角下各挂载 PVC 的实时逻辑/全闪/S3 用量 |
| `arcio_node_pvc_meta_ops_total` | `node`, `namespace`, `pvc`, `volume_id` | Counter | 单节点视角下各挂载 PVC 的元数据操作累计次数 |

---

## 6. 极简三阶段工程研发路线图

聚焦“纯 K8s 混闪文件系统 CSI”后，整套系统无任何重型第三方协议栈包袱，核心自研 Rust 代码量严格收敛在 **`6,000 ~ 7,500 行`** 以内，可按三个清晰里程碑快速迭代交付：

1. **阶段一 —— M1：零数据库、零跨机文件锁的全闪多 PVC 治理 CSI 底座（约 `2,800 LOC`）**
   * 完成 `arcio-controller`（K8s `Lease` 选主）与 `arcio-node`（按需 Watch 本机 PVC 配置、`pathPattern` 可读命名、`fsGroupPolicy: File`、热/冷舱壁隔离及极端 `SIGKILL` 死挂载自动重挂自愈）单进程多 PVC 复用框架，含 Linux 6.12+ `fuse-over-io-uring`、`st_size > 0` 零 `getxattr` 短路、`FOPEN_NOFLUSH`、`1MiB max_pages`、自适应 Dcache TTL 与 `RESOLVE_IN_ROOT` 安全边界；
   * 打通通路一（读写双开 `FUSE Passthrough` + `200ms` `fstat` 采样）、通路二（`splice` 零拷贝严控与限流，兼容 `mmap`）及 `FUSE_COPY_FILE_RANGE / FICLONE` 服务端拷贝下推；
   * 交付 PVC 级三元 Quota（Per-CPU 微批预领、`df -h / df -i`、`O_DIRECT` 星型槽位同步、满额 Controller 内存 gRPC 预支及 Static PV / `subPath` 共享）、在线动态 Meta/Data QoS、双层回收站（短命文件过滤 + 满额自动 FIFO 腾退）、容器内虚拟面板 `/.arc_stats` 及 Prometheus 指标导出。
2. **阶段二 —— M2：单卷单责任节点 S3 `.tar` 混闪分层与平滑迁移工具（约 `2,600 LOC`）**
   * 实现每 PVC 单一冷化责任节点（Single Tiering Owner）、底座 `noatime` + 内存时间轮布隆过滤器热度追踪与后台 `Tiering Worker`（按目录序 `64MiB` 未压缩 `.tar` 拼装、`XXH3-64` 校验、忽略 `ctime` 的 `(mtime, size)` 安全掏空及回收站 10 分钟高优下沉）；
   * 实现通路三冷读（DNS 多 IP 轮询连接池、大文件 `4 x 4MiB` 条带化并发 `Range GET`、`FUSE_LSEEK` 稀疏空洞防护）、顺序度检测 L1 弹性内存预取池（`MADV_DONTNEED` 自动归还）及无锁临时文件原子 `rename` 写时转热；
   * 完成无数据库 S3 引用增减折叠 GC、尾文件重打包回收，以及 **JuiceFS 冷热分流直迁工具 `arcctl migrate` 与外部 S3 秒级只读挂载 `arcctl import-s3`**。
3. **阶段三 —— M3：无损热升级、零拷贝克隆、慢请求追踪与本地 NVMe L2 缓存（约 `1,900 LOC`）**
   * 实现 K8s DaemonSet `maxSurge: 1` + `SCM_RIGHTS` `/dev/fuse` 句柄无缝交接热升级，以及可选宿主机本地临时 NVMe 不可变冷对象 L2 环形块缓存；
   * 交付冷热混合目录秒级零拷贝克隆（`cp -r --reflink=auto`）、数据集并发 `warmup`（含 `initContainer` 阻塞预热范式）、`user.arc.pin` 热钉住、按需慢请求实时诊断 `arcctl trace` 与在线配额对账 `arcctl quota-reconcile`；
   * 提供开箱即用的 Helm Chart 并完成大规模小文件、PyTorch `DataLoader` 与故障注入 E2E 验收测试。
