# ArcIO 常见扩展功能建议与工程实施方案

本文档在 ArcIO 既有核心设计（全闪热底座 + 可选 S3 双态分层、NFS/NVMe-oF/S3 全协议 RDMA、多租户 `root` 隔离、目录级三元配额与自适应双档位 QoS、`O(1)` 快照与回收站、Kubernetes CSI 直通）的基础上，系统梳理生产级企业存储与大规模 AI 智算场景下**最常被要求补齐的关键常见功能**，并给出严格契合 ArcIO 极简架构哲学的**落地实施方案**。

---

## 1. 扩展功能准入原则（架构红线）

任何新增功能均不得破坏 ArcIO 赖以立身的极简高性能底座，所有方案设计必须满足以下四条硬性约束：

1. **严守 `Zero-DB / Zero-etcd` 铁律**：严禁为新功能引入 MySQL、PostgreSQL、TiKV、RocksDB 或 `etcd`。所有新增控制状态必须收敛于底层全闪 Inode 的 `user.arc.*` 扩展属性、`/mnt/flash/.arc_ctrl/` 下的原子版本化配置文件，或按节点分片的无锁槽位/追加日志中。
2. **热路径零性能退化**：对于未开启特定管控策略（如未限流、未加 WORM 锁）的活跃热文件，必须保持 `100% FUSE Passthrough` 与 `ublk` 内核零拷贝直通，不得因增加扩展功能而在 `read/write` 热路径插入用户态拦截。
3. **单节点极低资源预算**：新增后台协程、缓存与审计队列必须严格受控，保证计算宿主机/DPU 上单 `arcd` 进程基线常驻内存稳定在 **`< 64 MiB`**（核心态 `< 48 MiB`），无业务负载时空闲 CPU 保持 **`≈ 0.0%`**。
4. **最大化复用内核与协议标准**：优先采用 Linux 内核原生机制（如 `systemd FDSTORE`、`UBLK_F_USER_RECOVERY`、标准 POSIX/NFSv4 ACL `xattr`）及行业标准接口（AWS S3 IAM/STS、S3 Object Lock、KMIP），通过 Rust `Cargo Feature` 实现按需裁剪编译。

---

## 2. 建议扩展功能全景矩阵与优先级分级

结合企业级 NAS/SAN/对象统一存储与 AI 数据平台交付经验，建议按 **P0（生产上线必选）**、**P1（企业合规与研发提效核心）**、**P2（多站点灾备与生态体验进阶）** 三个梯队分批演进：

| 模块域 | 建议实现的具体常见功能 | 解决的核心业务痛点 | 优先级 | 建议排期 | 运行时资源增量 |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **一、主动数据编排与智能生命周期 (ILM)** | 1. 跨节点并发数据集预热 (`warmup`)<br/>2. 热数据钉住 (`pin`) 与主动立即释空 (`evict`)<br/>3. 按后缀/大小/账龄的规则化分层策略 | AI 训练前消除冷数据首轮读取抖动；防止核心底座模型/索引小文件被误淘汰至 S3 | **P0** | M3.5 | `< 2 MiB`（复用现有 Tiering Worker） |
| **二、无损热升级与崩溃一致性自愈** | 1. FUSE 句柄保留热升级 (`FDSTORE` / `SCM_RIGHTS`)<br/>2. `ublk` 块卷崩溃恢复 (`UBLK_F_USER_RECOVERY`)<br/>3. 在线无阻塞配额对账 (`reconcile`) 与孤儿包 GC | 单宿主机单 `arcd` 承载数十 Pod 时，日常版本升级不能断流报错；宿主机意外断电后配额与 S3 对象不泄露 | **P0** | M3.5 | `0 MiB`（仅升级/恢复瞬间生效） |
| **三、细粒度 IAM、跨协议权限对齐与审计** | 1. 租户内 S3 多子账号、Prefix 策略与无状态 STS<br/>2. S3 ↔ NFS/CSI 跨协议 UID/GID 及 POSIX/NFSv4 ACL 对齐<br/>3. 无锁异步安全与数据合规审计日志 (`Audit Log`) | 租户内多团队分权访问同一 Bucket；解决“S3 上传的文件在 NFS 侧权限属主错乱”；满足等保/金融审计溯源 | **P0 / P1** | M3.5 ~ M4 | `~4 MiB`（单节点无锁审计环形缓冲） |
| **四、高级数据保护、可写克隆与防勒索** | 1. 去中心化定时快照调度与保留策略<br/>2. 目录级毫秒级零拷贝可写克隆 (`Writable Clone`)<br/>3. 目录/对象 WORM 合规锁 (`Object Lock`) 与防勒索熔断 | 自动化周期性数据保护；多组 AI 实验基于百 TB 数据集秒级拉出独立可写分支；抵御误删库与勒索病毒加密 | **P1** | M4 | `< 1 MiB`（纯 `xattr` 与计数器驱动） |
| **五、租户级加密下沉与端到端完整性巡检** | 1. S3 冷数据每租户 KMS 信封加密（`64KiB` 分帧支持 Range）<br/>2. 端到端校验和 (`XXH3`/`CRC32C`) 与后台低优静默巡检 | 防止混闪 S3 运维侧窥探租户冷数据/快照；及时发现底层对象静默比特翻转（Bit-Rot）或丢包 | **P1** | M4 | `< 1 MiB`（AES-NI 硬件流式加解密） |
| **六、零扫盘异步灾备与数据事件总线** | 1. 基于世代变更日志 (`Epoch Journal`) 的跨集群异步灾备<br/>2. S3 / 文件系统变更事件通知 (`Webhook / Kafka`) | 十亿小文件场景下传统 `rsync` 扫盘不可行，需分钟级 RPO 异地容灾；新数据落盘自动触发下游 MLOps 流水线 | **P2** | M5 | `~2 MiB`（仅受保目录开启追加日志） |
| **七、租户自助体验与 AI 客户端生态** | 1. 基于虚拟 `xattr` 的容器内免特权自助工具 (`arc-user`)<br/>2. 内嵌零依赖轻量管控 API 与 Web 控制台<br/>3. Python `fsspec` / PyTorch 数据集原生协同加速库 | 租户在 Pod/NFS 内无需管理员介入即可查文件冷热状态并触发预热；直观查看目录容量热力图与自助恢复回收站 | **P2** | M5 | 可选特性（Web 静态包 `< 2 MiB`） |

---

## 3. 七大扩展模块详细工程实施方案

### 模块一：主动数据编排与智能分层生命周期引擎（ILM）`[P0]`

#### 3.1.1 业务痛点
现有分层机制以被动 `atime` 冷却与读取顺序度检测预取为主。但在千卡大模型训练启动前，用户需要**提前将指定冷数据集全量并发预热回全闪（或计算节点内存）**；同时希望将 `< 16KiB` 的元数据索引文件（如 `.idx`、`.json`、`.parquet.footer`）或活跃基础权重**永久钉在全闪层**，并在实验结束后将输出目录**立即释空下沉至 S3**。

#### 3.1.2 核心数据结构与架构设计
1. **新增 Inode 扩展属性 `user.arc.pin`**：
   * 取值规范：`flash`（永久驻留全闪，免疫水位淘汰）| `until=<unix_ts>`（租约期内驻留全闪，到期自动恢复正常淘汰）| `evict_now`（标记立即异步下沉）。
   * 目录继承语义：打在目录上的 `user.arc.pin` 对其下所有新建与存量子文件自动生效（内存 Dentry 随 `PolicyID` 一并缓存，0 额外 `getxattr` 开销）。
   * 配额联动：在 `PolicyStatDelta` 槽位结构中新增 `int64_t pinned_flash_bytes` 字段；当某目录 `pinned_flash_bytes > 0.9 * max_flash_bytes` 时通过 Prometheus 指标触发告警，防止钉住容量撑爆全闪水位。
2. **声明式 ILM 分层规则（扩展 `policies.json`）**：
   ```json
   "ilm_rules": [
     { "name": "pin-small-index", "max_size": "16KiB", "globs": ["*.idx", "*.json", "*.meta"], "action": "pin_flash" },
     { "name": "fast-offload-ckpt", "min_size": "128MiB", "globs": ["checkpoint-*/*"], "cool_after": "6h", "action": "tier_s3" },
     { "name": "default-policy", "cool_after": "336h", "action": "tier_s3" }
   ]
   ```
3. **无协调器跨节点分片并发预热（Lock-Free Sharded Warmup）**：
   * 管理员或 K8s 任务执行预热命令后，向 `/mnt/flash/.arc_ctrl/jobs/warmup_<job_id>.json` 原子写入预热任务单（目标路径、模式 `flash | ram-pack`、最大聚合带宽上限）。
   * 集群内所有在线 `arcd` 节点（通过 `stats/node_*.slot` 中 `timestamp_ms < 5s` 自动获知活跃节点有序列表 `Nodes[0..N-1]` 及自身序号 `my_rank`）并行遍历目标目录树，按确定性哈希分片认领回填工作：
     $$\text{OwnerRank}(\text{dir\_inode}) = \text{xxh3}(\text{dir\_inode}) \bmod N$$
   * 每个节点仅拉取归属自己分片的冷 `.tar` 包或大对象，以 `O_RDWR` + `flock` 原子水合回填全闪并清除 `user.arc.tier`（若期间文件已被业务改写则自动跳过），实现 **$N$ 台节点带宽线性叠加且零重复 S3 拉取**。

#### 3.1.3 CLI 与 Kubernetes 交互规范
```bash
# 钉住核心基础模型目录永不下沉 S3；任务跑完后立即将输出目录释空下沉释放全闪空间
arcctl tier pin /tenant-ai/models/deepseek-v3-base --permanent
arcctl tier evict /tenant-ai/jobs/run-20261208/outputs

# 调动全集群网关以最高 20GiB/s 并发将 S3 冷数据集预热回全闪层，并实时查看进度
arcctl tier warmup /tenant-ai/datasets/multimodal-100tb --mode flash --max-bw 20GiB/s --watch
```
* **K8s 原生协同**：支持在 PVC 上声明注解 `arcio.io/warmup-paths: "/train_v2"` 或提交轻量 `Job`（挂载该 PVC 并通过虚拟 `xattr` 触发预热就绪探针），确保 GPU Pod 调度启动即享 100% 全闪吞吐。

---

### 模块二：生产级无损热升级与崩溃一致性自愈 `[P0]`

#### 3.2.1 业务痛点
ArcIO 在 K8s 计算节点上采用“单宿主机单 `arcd` 进程多挂载点多路复用”架构以节省内存。若常规重启 `arcd` 导致 `/dev/fuse` 或 `/dev/ublkc*` 句柄关闭，宿主机上正在运行的数十个训练/数据库 Pod 会立即收到 `ENOTCONN` / `EIO` 挂载断连故障。此外，宿主机遭遇内核 Panic 或硬断电时，需要自动清理未提交完的半成品 S3 聚合包并校准配额统计微小偏差。

#### 3.2.2 无感热升级架构（FUSE FD Handoff + `ublk` User Recovery）

```mermaid
sequenceDiagram
    participant K as Linux Kernel (fuse_conn / ublk_drv)
    participant OLD as 旧版 arcd (v1.0)
    participant SYS as systemd FDStore / Unix Socket
    participant NEW as 新版 arcd (v1.1)

    Note over K,OLD: 升级前：Passthrough 热文件直通内核无影响；仅元数据与限流请求经 /dev/fuse
    OLD->>OLD: 1. 收到 SIGUSR2 热升级信号，停止从 /dev/fuse 取新请求（新请求安全暂存内核等待队列）
    OLD->>OLD: 2. 等待用户态在途请求排空 (< 20ms)，冻结内存 Inode lookup_cnt 状态表至 memfd
    OLD->>SYS: 3. 通过 SCM_RIGHTS / sd_pid_notify_with_fds 移交所有 /dev/fuse FD、监听句柄与状态 memfd
    SYS->>NEW: 4. 拉起新版 arcd --handoff，直接继承已初始化的 /dev/fuse FD 与 Inode 映射表（跳过 FUSE_INIT）
    NEW->>K: 5. 恢复消费 /dev/fuse 队列；旧进程安全退出（全程业务 I/O 停顿 < 30ms，0 报错）
```

1. **FUSE 挂载会话无缝交接**：
   * 处于 `FUSE Passthrough` 状态的热文件句柄由内核 `fuse_backing` 表直接持有，用户态交接期间**内核态读写完全不中断**。
   * 旧进程将每个租户挂载点的 `fuse_fd` 及活跃 `(nodeid -> underlying_path_fh, lookup_count)` 紧凑序列化至匿名共享内存 `memfd_create("arc_handoff")`（10 万打开文件仅约 `8 MiB`），通过本地控制域套接字 `SCM_RIGHTS`（或 `systemd` `FDSTORE=1`）移交新进程接管。
2. **`ublk` 块设备崩溃自愈**：
   * 初始化 `/dev/ublkb<N>` 时默认开启 Linux 6.1+ **`UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE`** 特性位。
   * 即使 `arcd` 遭遇极端 `SIGKILL` 崩溃，内核 `ublk` 驱动会自动挂起块请求队列而不向容器内 XFS/Ext4 报 I/O 错误；`arcd` 被守护进程毫秒级拉起后调用 `UBLK_CMD_START_USER_RECOVERY` 重新绑定 `/mnt/flash/.../<vol>.lvs` 并调用 `END_USER_RECOVERY`，挂起请求自动重发。
3. **S3 下沉轻量预写日志（WAL-lite）与在线无阻塞配额对账**：
   * **防孤儿 S3 对象**：每台节点在上传 `64MiB .tar` 前，先向本机专属 `/mnt/flash/.arc_ctrl/wal/tier_<node_id>.wal` 追加一条 `PREPARE <s3_key>` 记录；待包内所有文件写完 `user.arc.tier` 并 `ftruncate(0)` 后追加 `COMMIT <s3_key>`。若某节点心跳超时 `> 60s`，任意存活节点扫描其 WAL 中未 `COMMIT` 的 `s3_key` 执行幂等 `DeleteObject` 回收孤儿包。
   * **在线零停机配额校准（`arcctl quota reconcile`）**：记录校准起始时刻各节点槽位快照 $S(T_0)$，后台低优并发扫描目标策略目录汇总真实用量 $R$，最终结合扫描期间发生的新增槽位差值 $\Delta S(T_1 - T_0)$ 原子写入 `/mnt/flash/.arc_ctrl/stats/baseline.slot`，**全程不阻塞前台任何读写**。

---

### 模块三：企业级细粒度 IAM、跨协议身份对齐与安全审计 `[P0/P1]`

#### 3.3.1 业务痛点
在企业共享租户内（如一个拥有 80 名算法工程师的 AI 部门），所有成员共用同一对租户级 S3 Root AK/SK 极不安全；且当工程师 A 通过 S3 上传数据集后，工程师 B 在 K8s Pod / NFS 中查看时常出现 `UID/GID` 映射为 `root` 或匿名用户导致权限冲突；同时安全合规部门要求完整的删改与越权审计日志。

#### 3.3.2 无数据库 IAM / STS 与跨协议身份映射设计
1. **租户内多子账号与 Prefix 级策略表（`/mnt/flash/.arc_ctrl/iam/<tenant_id>.json`）**：
   * 每个子账号绑定独立的 `access_key`、使用集群主密钥加密的 `secret_key_enc`、**关联的租户内 POSIX `uid / gid` 及默认 `umask`**，以及兼容 AWS S3 语义的轻量 Prefix 规则（支持 `ReadOnly` / `ReadWrite` / `DenyDelete` 限定到具体 Bucket 与 Key 前缀）。
   * 所有 `arcd` S3 网关通过 `stat()` 监听 `mtime` 秒级热加载至内存哈希表，鉴权耗时 `< 200ns`。
2. **零状态（Stateless）STS 临时凭证签发**：
   * 实现标准 S3 `AssumeRole` 接口，签发的 `SessionToken` 采用自包含紧凑二进制载荷（含 `tenant_id`、`posix_uid/gid`、`allowed_prefixes`、`expire_ts`）外加租户 STS 主密钥的 `HMAC-SHA256` 签名——**任意网关节点仅凭内存密钥即可验签鉴权，无需任何集中式会话数据库**。
3. **S3 ↔ NFS/CSI 双向身份与 ACL 无损互通**：
   * **属主自动对齐**：当 S3 子账号（绑定 `uid=1008, gid=2000`）向统一视图桶写入对象时，`arcd` 自动在底层全闪按租户偏移落盘为 `Flash_UID = BaseUID + 1008`；NFSv4 / K8s Pod 内 `uid=1008` 的用户无需 `chown` 即天然拥有读写权限。
   * **POSIX ACL 与 NFSv4 ACL 全链路保留**：`arcd` 完整透传 `system.posix_acl_access`、`system.posix_acl_default` 与 `system.nfs4_acl` 扩展属性；当文件冷化打包进 `64MiB .tar` 时，所有 ACL 与自定义 `user.*` 属性均编码保存在标准 **POSIX.1-2001 `.tar` PAX Extended Header** 中，灾难解包或写时水合 100% 无损还原。
4. **无锁异步合规审计流水线（Tamper-Evident Audit Log）**：
   * 每节点开辟 `4 MiB` 无锁环形缓冲区（MPSC Ring Buffer），采集两类事件：
     * **控制面全量审计**：租户创建、配额/QoS 修改、快照/回收站清理、IAM 变更、鉴权失败（100% 记录，永不丢弃）；
     * **数据面按策略审计**：针对开启 `audit_level = "delete_only" | "full"` 的敏感目录，记录客户端 IP、协议（NFS/NVMe/S3）、映射 UID/AK、操作类型（`unlink/rename/setattr/worm_deny`）与目标路径。
   * 后台每秒将日志压缩刷入 `/mnt/flash/.arc_ctrl/audit/<YYYY-MM-DD>/node_<id>.jsonl.zst`（附带前一块 SHA-256 哈希链防篡改），并在封卷后立即高优卸载至后端 S3 长期留存。

---

### 模块四：定时快照编排、目录级秒级可写克隆与 WORM 防勒索保护 `[P1]`

#### 3.4.1 去中心化定时快照调度（Leaderless Cron Snapshot）
* 在 `policies.json` 中支持为任意策略目录或块存储卷配置周期快照策略（如 `hourly: 24, daily: 7, weekly: 4`）。
* 无需外部定时任务组件：集群内各 `arcd` 节点每分钟尝试以非阻塞 `flock(fd, LOCK_EX | LOCK_NB)` 获取 `/mnt/flash/.arc_ctrl/scheduler.lease`；抢到租约的唯一节点遍历到期策略，执行耗时 `0.1ms` 的 `O(1)` `dir_epoch` 递增（及过期历史快照世代清理），主节点下线后下一分钟自动由其他存活节点无缝接棒。

#### 3.4.2 十亿文件目录毫秒级零拷贝可写克隆（Writable Directory Clone）
为支撑 AI 数据工程“基于 50TB 清洗后基线数据集秒级拉出 10 个独立实验修改分支，且不占 500TB 全闪空间”的高频诉求，在只读 `.snap/` 基础上扩展**目录级 CoW 可写克隆**：

```mermaid
flowchart TD
    REQ["克隆目录 /tenant/exp/branch-a 访问相对路径 sub/data.parquet"] --> LOCAL{"branch-a 本地目录<br/>是否存在该实体或 Whiteout 墓碑?"}
    LOCAL -->|"存在 Whiteout (.arc_wh.data.parquet)"| ENOENT["直接返回 -ENOENT (已在分支内删除)"]
    LOCAL -->|"已存在本地分裂文件"| RW["直接走本地全闪热路径 / Passthrough 读写"]
    LOCAL -->|"本地不存在 (未修改)"| BASE["回退检索克隆基线 user.arc.clone_src = policy_src@epoch_5"]
    BASE -->|"只读打开 (O_RDONLY)"| ZERO_COPY["零拷贝共享读取源目录 .snap/epoch_5 对应文件<br/>(热块直读或冷 S3 .tar Range 流式直读，0 空间复制)"]
    BASE -->|"写打开 / 修改属性 (O_RDWR / unlink)"| COW["在 branch-a 本地按需创建父目录并 copy_file_range<br/>(或写入 Whiteout 墓碑)，增量计入 branch-a 独立配额"]
```

* **生命周期引用计数**：克隆关系登记在 `policies.json` 的 `active_clones` 列表中；只要 `policy_src@epoch_5` 仍被任一存活克隆分支引用，快照清理器（Reaper）即自动锁定保护 `epoch_5` 的 `.arc_snap_store` 数据块不被提前回收；也可随时执行 `arcctl clone flatten` 在后台异步将分支完全独立实体化。

#### 3.4.3 目录级 WORM 合规锁定（S3 Object Lock）与防勒索异常熔断
1. **双模式 WORM 防篡改（兼容金融合规与 S3 Object Lock 标准）**：
   * 通过目录/文件属性 `user.arc.worm = "mode=<gov|comp>,until=<ts>"`（同时映射 S3 `x-amz-object-lock-mode` 与 `retain-until-date`）统一在 `arcd` VFS 与 S3 入口强制拦截：
   * 在保留期届满前，任何针对已封存文件的 `unlink`、`rmdir`、`truncate`、`O_WRONLY / O_RDWR` 及覆盖 `rename` 均在内核陷入的第一时间直接拒绝并返回 **`-EPERM`**（S3 返回 `403 AccessDenied`）。
   * **`Compliance` 合规严苛模式**：即便租户 `root`、租户 S3 主账号甚至普通管理员执行删目录或缩减保留期均被硬拒绝；且基于集群各节点 `node_*.slot` 单调时钟共识交叉校验时间，防范单节点篡改系统时间绕过锁定。
2. **零扫盘勒索病毒异常行为自动快照熔断（Ransomware Guard）**：
   * 直接复用每秒刷新的 `PolicyStatDelta` 内存计数器：当检测到某一租户目录在短窗口（如 `30s`）内同时出现 **`unlink/rename` 速率突增 `> 10x` 历史基线 + 高频已知勒索后缀名命中（如 `.locked`, `.encrypted`）** 时：
   * `arcd` 在 **1 毫秒内自动触发一次带 `immutable` 防删锁的紧急 `O(1)` 快照（`.snap/ransom_guard_<ts>`）**，确保被加密覆盖前的历史数据 100% 留存在 `.arc_snap_store/` 中，同时向 Prometheus 抛出 `arc_security_ransomware_alert` 告警（可选策略自动将该目录降级为只读挂载冻结破坏）。

---

### 模块五：每租户下沉加密与端到端静默错误巡检 `[P1]`

#### 3.5.1 支持 HTTP Range 直读的 `64KiB` 分帧客户端信封加密
当企业将冷数据、回收站与快照卸载至共享混闪 S3 对象池（甚至公有云低频对象存储）时，往往要求**数据在离开 `arcd` 前完成每租户独立密钥加密**，同时**绝不能破坏冷文件单次 `Range GET` 随机直读性能**：
* **两级信封密钥体系（Envelope Encryption）**：
  * 外部对接企业 KMS（HashiCorp Vault / 标准 KMIP / 云 KMS），为每个租户维护主密钥 `KEK`（缓存在 `arcd` 经 `mlock()` 锁定的防换页安全内存区，支持定期密钥轮转）。
  * 每次生成 `64MiB .tar` 聚合包、大文件分片或块快照 `4MiB` 稀疏块时，本地随机生成唯一 `256-bit DEK` 与 `96-bit BaseIV`，用租户 `KEK` 封装后的 `Wrapped_DEK` 存入 S3 对象元数据 `x-amz-meta-arc-dek`。
* **`64KiB` 独立 AEAD 加密帧设计（兼顾强安全与任意偏移 Range 直读）**：
  * 不对整个 `64MiB` 对象做单流加密，而是按 **`64KiB` 明文帧**切分，每帧使用 `AES-256-GCM`（Nonce 取 `BaseIV XOR frame_index`，防帧重排篡改）独立生成 `16 Bytes` 认证标签（空间膨胀率仅 **`0.024%`**）。
  * **冷读收益**：读取 `.tar` 内任意偏移 `[off, off+len)` 的小文件时，`arcd` 仅需对齐计算起止帧号，通过单次标准 S3 `Range GET` 拉取对应密文帧并在内存利用 CPU `AES-NI` 指令集流式验签解密（单核解密吞吐 `> 8 GiB/s`，首字节延迟增加 `< 0.05ms`）。

#### 3.5.2 端到端数据校验和与后台静默巡检（End-to-End Integrity & Scrubbing）
* **写入零额外遍历计校验**：冷化打包或上传大对象时，在流式读取内存缓冲区的同一趟 CPU 流水线中计算硬件加速 **`XXH3-64` / `CRC32C`** 摘要，写入 `user.arc.tier`（如 `...&csum=9a8f12c4`）与 `.tar` PAX Header。
* **冷读即时校验与后台巡检器**：每次冷读或写时转热水合自动核对校验和，一旦发现底层 S3 静默比特翻转立即阻断脏数据返回并上报告警；支持低优先级后台巡检任务 `arcctl scrub start /tenant-a --rate 200MiB/s` 定期抽检存根与后端 S3 对象引用完整性。

---

### 模块六：基于世代变更日志的跨集群异步灾备与数据事件总线 `[P2]`

#### 3.6.1 零扫盘跨集群异步灾备复制（Epoch-Journal Async DR）
传统文件存储异地灾备依赖周期性目录树扫描比对（类 `rsync`），在十亿小文件场景下仅单次扫盘就耗时十余小时。ArcIO 直接复用自身的 **`Epoch` 快照状态机**实现零扫盘分钟级 RPO 异步复制：

```mermaid
sequenceDiagram
    participant P as 主集群 arcd 节点群 (Primary)
    participant J as /mnt/flash/.arc_ctrl/journal/
    participant DR as 灾备复制协程 (DR Replicator)
    participant S as 备集群 ArcIO / 异地灾备 S3 (Standby)

    P->>J: 1. 对开启 DR 的目录，常规写入顺带向本节点 epoch_{E}_node_{id}.jnl 追加 64B 变更路径记录
    DR->>P: 2. 到达 RPO 周期（如每 5 分钟），原子递增目录世代 E -> E+1（封存所有节点世代 E 的日志）
    DR->>J: 3. 并发读取封存的 epoch_{E}_*.jnl，在内存按最终路径折叠去重（如先建后删直接抵消）
    DR->>S: 4. 仅增量传输世代 E 的存活变更文件与已打包好的 64MiB .tar 对象，备端原子推进一致快照点
```

* **极致效率**：若 5 分钟内十亿文件目录中仅变更了 2 万个文件，封存的变更日志仅约 `1.2 MiB`，无需触碰其余 9.9998 亿个静止 Inode，10 秒内即可完成跨机房增量同步，且备集群随时挂载在一致性快照世代上可秒级接管业务（RTO `< 1 分钟`）。

#### 3.6.2 轻量数据事件通知总线（S3 Event Notification & File Webhook）
* 复用同一套每节点无锁变更采集通道，支持按目录或 S3 Bucket Prefix 配置事件订阅规则（过滤后缀如 `.parquet`、`.safetensors` 的 `Created / Deleted` 事件），以微批（Micro-batch JSON）异步推送至外部 **HTTP Webhook / Kafka / NATS**，无需轮询目录即可自动触发下游数据清洗、特征入库或 RAG 向量化任务。

---

### 模块七：租户自助服务体验与 AI 客户端生态加速 `[P2]`

#### 3.7.1 容器/NFS 内免特权虚拟扩展属性交互（Virtual `xattr` Self-Service）
在多租户安全隔离架构下，租户在 K8s Pod 或 Guest VM 内仅挂载了业务数据目录，**网络上绝不允许直连底层存储管理面或执行管理员 `arcctl`**。为赋予租户安全便捷的自助可观测与数据编排能力，`arcd` 在 VFS 层拦截一组**虚拟只读/受控控制属性**：
* **自助查询冷热分层与目录实时配额**（零外部依赖，直接用系统自带 `getfattr` 或轻量封装脚本 `arc-user`）：
  ```bash
  # 在租户容器内查看某文件的真实分层位置（HOT 全闪 / RAM_PACK 内存缓存 / COLD S3）
  getfattr -n user.arc.vstat ./train_001.tar
  # 返回: tier="COLD_PACK", logical_size=10485760, flash_bytes=0, pack_cached=true

  # 在租户容器内查看当前工作目录的三元配额剩余额度与实时 QoS 状态（替代只能看单一数值的 df -h）
  getfattr -n user.arc.vquota .
  # 返回: logical="14.2Ti/20.0Ti", flash="1.8Ti/2.0Ti (watermark:90%)", inodes="12.4M/50.0M", qos_throttled_ms=0
  ```
* **租户自助触发受控预热与快照浏览**：租户对自身目录执行 `setfattr -n user.arc.vcmd -v "warmup"` 时，`arcd` 校验租户配额与并发度限制后自动将其加入低优预热队列，实现**零管理端口暴露的纯 POSIX 原生自助交互**。

#### 3.7.2 内嵌零依赖管控 API 与轻量可视化控制台
* 在 `arcd` 二进制中可选编译轻量管控网关（`arcd --enable-console 0.0.0.0:9109`，基于 Rust `axum` + 单文件静态前端资源 `< 2 MiB`，无需 Node.js 或外部数据库）：
  * **运维全局视图**：基于 `stats/node_*.slot` 实时渲染网关/宿主机存活拓扑、各租户全闪水位 vs S3 节省率对比、目录级 QoS 限流排行（Top-N Throttled Directories）。
  * **租户自助门户（对接企业 OIDC/LDAP）**：可视化浏览 `.snap/` 快照时间轴与 `.trash/` 回收站并一键点击恢复、在线申请扩容配额、生成子账号 S3 STS 临时访问令牌。

#### 3.7.3 AI 训练生态客户端插件（`arcio-fsspec` & PyTorch `ArcDataset`）
* 提供纯 Python 轻量胶水包 `arcio`（底层自动探测运行环境）：
  * 当运行在挂载了 ArcIO CSI / NFS 的计算节点上时，自动在每个 Epoch Shuffle 确定采样分片列表后，提前 `2~3` 个 Batch 通过虚拟 `xattr` 向本机 `arcd` 下发异步 `.tar` 整包内存预取提示（Prefetch Hint），将冷数据混合训练的 GPU DataLoader 等待时间压降至 **`0`**；
  * 当远程跨集群直连对象接口时，自动优先协商启用 **`S3 over RDMA (Verbs Split-Plane)`**，将大模型 Checkpoint 直接从 GPU 显存/Pinned Host Memory 单边 `RDMA_WRITE` 落盘。

---

## 4. 演进路线图衔接、代码体量与风险防控

### 4.1 与既有 M1~M3 研发路线图的无缝衔接

在 [multitenancy-qos-observability.md](multitenancy-qos-observability.md) 定义的 M1~M3 核心底座交付后，按以下三个增量里程碑平滑推进，所有高级模块均采用 **Rust Workspace 模块化插件与 Feature Flag 隔离**，核心热路径代码保持绝对精简：

```mermaid
gantt
    title ArcIO 扩展功能分阶段实施路线图
    dateFormat  YYYY-MM-DD
    axisFormat  %Y-%m

    section 既有核心底座
    M1 全闪多租户内核 + NFS/CSI + Quota/QoS     :done, m1, 2026-01-01, 2026-03-01
    M2 可选 S3 双态分层 (.tar 聚合 + 内存预取)  :done, m2, 2026-03-01, 2026-05-01
    M3 SPDK NVMe-oF + 双模 S3-RDMA              :active, m3, 2026-05-01, 2026-07-01

    section M3.5 生产稳态与主动编排 (P0)
    FUSE FDSTORE 热升级 & ublk 崩溃自愈         :m35_1, 2026-07-01, 2026-08-01
    WAL-lite 孤儿包回收 & 在线无阻塞配额对账    :m35_2, 2026-07-01, 2026-08-01
    跨节点分片并发预热 / Pinning / ILM 规则     :m35_3, 2026-08-01, 2026-09-01

    section M4 企业安全合规与高级保护 (P1)
    无数据库 S3 IAM/STS + 跨协议 UID/ACL 对齐   :m4_1, 2026-09-01, 2026-10-01
    无锁合规审计日志 + 64KiB 分帧 KMS 信封加密  :m4_2, 2026-09-01, 2026-10-01
    定时快照 + 目录零拷贝可写克隆 + WORM/防勒索 :m4_3, 2026-10-01, 2026-11-01

    section M5 异地灾备与生态体验 (P2)
    Epoch Journal 零扫盘异步灾备 & 事件 Webhook :m5_1, 2026-11-01, 2026-12-01
    虚拟 xattr 租户自助工具 + 轻量控制台 + AI SDK:m5_2, 2026-12-01, 2027-01-01
```

### 4.2 新增代码规模与资源开销核算

| 模块组件 | 预估新增 Rust 代码量 | Cargo 编译开关 | 宿主机常驻内存增量 | 热路径延迟影响 |
| :--- | :---: | :--- | :---: | :---: |
| 主动预热 / Pinning / ILM 引擎 | `~800 LOC` | 默认开启 | `< 1.5 MiB` | `0`（仅后台与 `open` 冷分支） |
| FUSE `FDSTORE` 热升级 + `ublk` 自愈 + 对账 | `~1,100 LOC` | 默认开启 | `0 MiB`（交接后即释放 `memfd`） | `0` |
| S3 IAM/STS + 跨协议 ACL + 无锁审计 | `~1,400 LOC` | `feature = "iam-audit"` | `~4.0 MiB`（环形缓冲可配） | `< 200 ns`（内存哈希鉴权） |
| 定时快照 + 目录可写克隆 + WORM/防勒索 | `~1,300 LOC` | `feature = "data-pro"` | `< 1.0 MiB` | 未锁热目录 `0` 开销 |
| `64KiB` 分帧 KMS 信封加密 + 完整性巡检 | `~900 LOC` | `feature = "encryption"` | `< 1.0 MiB`（`mlock` 密钥池） | 热文件 `0`；冷读 `+0.05 ms` |
| Epoch Journal 异步灾备 + 事件总线 | `~1,200 LOC` | `feature = "dr-event"` | `~2.0 MiB`（仅 DR 目录分配） | 非 DR 目录 `0` 开销 |
| 虚拟 `xattr` 自助 + 内嵌控制台 + Python 包 | `~1,500 LOC` | `feature = "console"` | 计算节点不开启（仅网关开启） | `0` |

> **总体工程约束达成度**：即使全功能开启，计算宿主机上的 `arcd` 进程总常驻内存依然严格控制在 **`56 MiB` 以内**，完全保留单二进制、零外部数据库、零 `etcd` 的极简架构优势。

### 4.3 关键技术风险与工程应对措施

| 潜在工程风险 | 触发场景 | 应对与兜底设计 |
| :--- | :--- | :--- |
| **FUSE 热升级期间内核态状态不一致** | 旧进程移交 `/dev/fuse` 时恰有内核 `FORGET` 或未决写回请求 | 交接前仅停止读取新请求并排空在途用户态协程（`< 20ms`），未读取请求天然保留在内核 `fuse_iqueue` 链表中由新进程无缝续读；若新进程启动自检失败，旧进程直接恢复事件循环回滚升级 |
| **并发预热打满存储网影响在线业务** | 用户对 100TB 冷目录发起全速 `warmup` 争抢 S3 与全闪写入带宽 | 预热回填 I/O 强制纳入所属租户与集群全局后台令牌桶（`bg_tier_bw_limit`），且当检测到前台业务 `arc_qos_throttled` 或 I/O 延迟上升时自动退避降速 |
| **可写克隆（Writable Clone）层级过深** | 用户基于克隆分支再嵌套创建多层子克隆导致查找链变长 | 限制克隆最大嵌套深度 `<= 3`（超出时提示先执行后台 `arcctl clone flatten` 扁平化），且内存 Dentry 缓存直接将未修改文件指针解析到最终物理基线 Inode，读取复杂度恒为 `O(1)` |
| **WORM Compliance 模式下系统时钟漂移** | 单台宿主机 NTP 异常快进导致误判保留期已过 | `arcd` 综合本机单调时钟与 `/mnt/flash/.arc_ctrl/stats/node_*.slot` 中全集群存活节点心跳时间戳的**中位数（Cluster Median Time）**判定 WORM 到期时间，彻底免疫单机时钟篡改与漂移 |
| **KMS 外部密钥服务短暂不可达** | 网络抖动导致 S3 冷化或冷读无法请求外部 Vault/KMIP 解封密钥 | `arcd` 在 `mlock()` 安全内存中带 TTL 缓存已解封的租户 `KEK`（如 `24h`）；KMS 短暂断连期间存量租户冷热读写与下沉 100% 正常运转，同时触发 KMS 连通性告警 |
