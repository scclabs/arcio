# Changelog

All notable changes to `arcio` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.2.0] - 2026-12-19

Major feature, performance, security, and HA reliability release of **ArcIO** (`csi.arcio.io`).

### Added

- **K8s-Native USRBIO Shared-Memory Ring Fast Path (`/.arc_usrbio`) & `arcctl bench-usrbio`** ([#17](https://github.com/scclabs/arcio/pull/17)):
  - Exposes a hidden node-local virtual Unix domain socket `<mountpoint>/.arc_usrbio` (`ARC_USRBIO_NODEID = 4`, never persisted on GPFS; binds via `/proc/self/fd/<dirfd>` to bypass Linux's 108-byte `sun_path` limit on Kubelet staging paths).
  - Negotiates `ring_memfd` + `data_memfd` + `sq/cq eventfd` over `SCM_RIGHTS` with `openat2(RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS)` and `SO_PEERCRED` enforcement, bypassing `/dev/fuse` with batched `io_uring` `submit_rw_batch` while enforcing ArcIO quota, QoS, and S3 cold-tier reads.
  - Added `arcctl bench-usrbio` CLI benchmark subcommand (`--mode write|read`, `--qd`, `--bs-kb`, `--fsync`).
- **Per-PVC I/O Profiles & Kernel Writeback Control** ([#17](https://github.com/scclabs/arcio/pull/17)):
  - Added `ioProfile` (`arcio.io/io-profile: "default" | "stream-direct"`, live hot-reloadable) and `writebackCache` (`arcio.io/writeback-cache: "true" | "false"`) StorageClass parameters and PVC annotations.
- **Zero-Dependency Linux `io_uring` Engine & Single-File NVMe L2 Ring Cache** ([#17](https://github.com/scclabs/arcio/pull/17)):
  - Added pure-Rust `UringRing` (`IORING_OP_WRITEV`, `IORING_OP_READ`, `IORING_OP_WRITE`, `submit_rw_batch`) with transparent fallback.
  - Replaced per-object NVMe L2 cache files with a single pre-allocated `arcio_l2_ring.dat` 4096-aligned `O_DIRECT` + `io_uring` ring store with XXH3-64 verification, restart recovery, and lock-free `seq_no` optimistic reads.
- **Active-Mount `CheckVolumeInUse` RPC & Cross-Target CI** ([#18](https://github.com/scclabs/arcio/pull/18)):
  - Added `CheckVolumeInUse` internal gRPC RPC guarding `DeleteVolume` against deleting actively mounted volumes across 2-replica HA controllers, and added `x86_64-unknown-linux-musl` cross-target clippy to GitHub Actions CI.

### Performance

- **3FS-Inspired Write & Read Pipeline Upgrades (Verified on `bz1-dev1`, Linux 5.15 + IBM GPFS)** ([#17](https://github.com/scclabs/arcio/pull/17)):
  - Zero-copy `MmapInBuf` ownership swap in `writebuf` with in-place unaligned split-tail coalescing, 2s `periodic_sync` background flushing, `PageArena` `io_uring` batched `WRITEV`, and automatic FUSE-side `FOPEN_DIRECT_IO` on `O_WRONLY` handles (13/13 POSIX preserved).
  - **`[F1]` 6 GiB Single-Stream Write (`bs=1M`, `end_fsync=1`)**: default `O_RDWR` `fio` improved `499.7 → 561.7 MiB/s` (`p99 2,703 → 2,245 us`), default `O_WRONLY` (`cp`/`tar`/`dd`/`torch.save`) jumped to `1,269~1,424 MiB/s`, per-PVC `stream-direct` reached `905.8 MiB/s` (`+81.3%`, `p99 1,597 us`), and USRBIO reached `1,542.8 MiB/s` (`qd=1`) / `1,995.2 MiB/s` (`qd=8`, e2e `1,986.7 MiB/s`, surpassing pure GPFS e2e `1,375.0 MiB/s` by `+44.5%`; `qd=8` read `3,928.6 MiB/s`).
  - **`[F2]` 8 GiB 8-Stream Write (`bs=128K`, `end_fsync=1`)**: default improved `2,544.9 → 2,814.2 MiB/s`; per-PVC `stream-direct` surged to `5,418.0 MiB/s` (`+112.9%`, e2e `2,730.4 MiB/s` surpassing pure GPFS `2,627.6 MiB/s` with `p99 383.0 us` — 5.3x lower than pure GPFS).
  - **Cross-Node Reads & Metadata**: `[F3-A]` warm read reached `10,836.0 MiB/s` (`Cold S3` `10,343.4 MiB/s`), `[F3-B]` warm 4KB random read reached `4.37M IOPS` (`17.06 GiB/s`), `[F4]` Cold S3 `.tar` small-file reads topped all contenders (`1,799 / 5,023 files/s`), and all 5 `[F7-A]` 16-dir sharded metadata write ops outperformed raw GPFS.

### Security

- **Deep Code Audit Hardening Across USRBIO, FUSE, S3, CLI & NetworkPolicy** ([#18](https://github.com/scclabs/arcio/pull/18)):
  - Enforced kernel-verified per-connection read-only checks in USRBIO (`mount_dir_fd` `SCM_RIGHTS` verified via `fstat` + `fstatvfs(ST_RDONLY) == 0`), closing read-only bypasses for both CSI `readOnly: true` and container `volumeMounts[].readOnly: true` mounts while preserving full-speed USRBIO reads.
  - Enforced Linux `F_SEAL_SHRINK` on USRBIO client SHM memfds, wake FD type validation, `O_CREAT | O_EXCL` TOCTOU elimination, per-directory `+x` traversal checks with `RESOLVE_NO_SYMLINKS`, and rejection of reserved internal filenames (`.arc_tmp.*`, `.arc_stats`, `.arc_usrbio`, `.trash`).
  - Blocked non-root `user.arc.pin` growth past `pin_max_file_size`, blocked writes/creates/symlinks inside `/.trash` and root `.arc_tmp.*`, restricted port `9809` ingress to intra-namespace pods, hardened S3 config/XML/HTTP1/multipart error parsing, and sanitized external S3 keys in `arcctl import-s3`.

### Fixed

- **Concurrency, Crash Consistency, Data Integrity & HA Fixes** ([#18](https://github.com/scclabs/arcio/pull/18), [#19](https://github.com/scclabs/arcio/pull/19)):
  - Cleared `FOPEN_NOFLUSH` so `fcntl(F_RDLCK)` on `O_RDONLY` FDs releases immediately on `close()`, fixed cold-inode hydration self-deadlock via shared-OFD `dup` + RAII lock downgrade, fixed `writebuf` split-tail coalescing & flush ordering before `O_TRUNC`/`lookup`/`utimens`/USRBIO I/O, and fixed `InodeTable` ABA/refcount races.
  - Hardened `io_uring` ring poisoning/short-write handling, NVMe L2 cache header validation/eviction consistency, large-chunk cache eviction/completion races, Standby controller `/metrics` syncing, concurrent quota slice accounting, `quota-reconcile` epoch preservation, and atomic `BlobLedger` ref-delta accounting.
  - Completed controller-side PVC expansion without kubelet 60s `FileSystemResizePending` stalls (`node_expansion_required: false`, monotonic `status.capacity` / `status.allocated_resources` / `.meta.json` capacity resolution) ([#19](https://github.com/scclabs/arcio/pull/19)).
  - Allowed same-namespace `arcio-controller` Standby-to-Leader ingress on TCP port `9107` in `arcio-controller-ingress` NetworkPolicy for `CheckVolumeInUse` during `DeleteVolume`, and flushed remaining mounted volumes immediately on `NodeUnstageVolume` ([#19](https://github.com/scclabs/arcio/pull/19)).
  - Fixed README/docs OCI `ghcr.io` deployment sources and Markdown table/bold/strikethrough formatting ([#16](https://github.com/scclabs/arcio/pull/16)).

### Release Artifacts

- **Container Images (`linux/amd64`)**: `ghcr.io/scclabs/arcio:0.2.0` (`v0.2.0`, `latest`) & `mir.blsc.cn/scclabs/arcio:0.2.0` (`v0.2.0`, `latest`)
- **Helm Chart (OCI)**: `oci://ghcr.io/scclabs/charts/arcio:0.2.0` (`arcio-0.2.0.tgz`)
- **Static Linux Binaries**: `arcio-v0.2.0-linux-amd64.tar.gz` (`arcd`, `arcctl`) + `SHA256SUMS`

## [v0.1.0] - 2026-12-19

Initial SemVer release of **ArcIO**, a Kubernetes-native, Zero-DB hybrid-flash CSI filesystem (`csi.arcio.io`) combining an existing RWX all-flash backing filesystem with S3-compatible object storage.

### Added

- **Core Hybrid-Flash CSI Filesystem & Rust Workspace (`arcd`, `arcctl`, `arcio-fuse`, `arcio-csi`, `arcio-s3`, `arcio-common`)** ([#3](https://github.com/scclabs/arcio/pull/3)):
  - Single-binary `arcd` daemon (`controller` + `node` modes) multiplexing all node PVC FUSE sessions inside one lightweight process (`< 32 MiB` idle RSS).
  - Full Kubernetes CSI Controller & Node driver (`csi.arcio.io`) with dynamic provisioning (`pathPattern` readable volume layouts), online `ControllerExpandVolume` / `NodeExpandVolume` expansion, `fsGroupPolicy: File`, and Helm chart (`charts/arcio`).
  - PVC-granularity ternary quota governance (total logical capacity + flash hot watermark + max inodes, exposed natively to `df -h` / `df -i`) and live PVC annotation QoS hot-updates (`meta-iops`, `read-bw`, `write-bw`, `data-iops`).
  - Transparent S3 cold tiering via uncompressed `64 MiB .tar` small-file packs and streaming large objects (`>= 16 MiB`), with `user.arc.pin` / `pinMaxFileSize` flash pinning, `user.arc.warmup` background hydration, `cp --reflink=auto` zero-copy cloning, and `/.arc_stats` virtual telemetry file.
  - Dual-tier trash protection: container-level `/.trash` (with short-lived / `.tmp` bypass, `mv` instant restore, and FIFO quota eviction) and cluster-level `.vol_trash` soft-delete protection with `arcctl pvc-restore`.
  - Operations & migration CLI (`arcctl`): `info`, `quota-reconcile`, `trace`, `warmup`, `pvc-trash-list`, `pvc-restore`, `migrate` (hot/cold split migration from legacy JuiceFS/POSIX trees), and `import-s3` (zero-copy external S3 data lake stub import).
  - Prometheus `/metrics` endpoints for Controller and Node plus least-privilege RBAC and NetworkPolicies.
- **V2 Full-Handle `SCM_RIGHTS` Hot-Upgrade Handoff, Atomic RWX Hydration, Strict WriteBuf Toggle & Controller HA** ([#14](https://github.com/scclabs/arcio/pull/14)):
  - Transfers active open file handles (`Hot` / `HotLazyRead` / `ColdRead` / `VirtualStats`), open directory handles (`DirStream` FDs), POSIX/flock lock tables, and unlinked open-file state across DaemonSet `maxSurge: 1` rolling upgrades with zero workload errors.
  - Serializes concurrent RWX cold-stub CoW hydration with cross-node `F_OFD_SETLK(F_WRLCK)` and atomic stub retirement, and upgrades background warmup hydration to crash-atomic `.arc_tmp` + `fdatasync` + `rename`.
  - Adds `--writebuf-enabled` / `ARCIO_WRITEBUF_ENABLED` / Helm `node.writeBufEnabled` toggle for strict synchronous `pwrite` durability mode, plus lock-free S3 transport circuit breaker.
  - Defaults `controller.replicas: 2` HA with K8s `Lease` leader election (`arcio.io/leader-addr`), gRPC `x-arcio-leader` standby redirect, and leader-only PVC Prometheus series export (`arcio_controller_is_leader`).
- **Automated CI, CLI Version Reporting & Release Tooling** ([#15](https://github.com/scclabs/arcio/pull/15)):
  - Added GitHub Actions CI (`.github/workflows/ci.yml`) running `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, release binary builds, `helm lint`, and `helm template` validation.
  - Added `--version` support to `arcd` and `arcctl`, OCI image metadata labels in `Dockerfile`, and `lint` / `helm-lint` / `helm-template` / `helm-package` targets in `Makefile`.
- **Architecture, Operations & Fair Benchmark Documentation** ([#1](https://github.com/scclabs/arcio/pull/1), [#2](https://github.com/scclabs/arcio/pull/2), [#4](https://github.com/scclabs/arcio/pull/4), [#5](https://github.com/scclabs/arcio/pull/5), [#6](https://github.com/scclabs/arcio/pull/6), [#11](https://github.com/scclabs/arcio/pull/11), [#13](https://github.com/scclabs/arcio/pull/13)):
  - Complete design docs (`docs/architecture.md`, `docs/csi-governance-and-operations.md`), cross-node fair benchmark reports vs pure GPFS and JuiceFS CE (`docs/benchmarks.md`), and automated E2E / POSIX / performance test suites (`tests/`).

### Performance

- **Extreme Data I/O & Metadata Optimizations** ([#8](https://github.com/scclabs/arcio/pull/8), [#10](https://github.com/scclabs/arcio/pull/10), [#11](https://github.com/scclabs/arcio/pull/11)):
  - Exclusive blocking `/dev/fuse` wakeup with `SIGUSR1` handoff, `MmapSlab4M` userspace write-behind pipeline + `PageArena` 4 KiB random-write coalescing, 64-sharded lock-free `InodeTable`, SeqLock quota snapshots, and 0-syscall `HotLazyRead` / `ColdRead` open paths.
  - 5x faster cross-node cold S3 large reads (`2,848~3,419 MiB/s`, `flash_bytes=0`) via multi-IP HTTP/1.1 keep-alive pool, zero-copy `MADV_HUGEPAGE` THP slab streaming with progressive futex wakeups, and automatic idle memory reclamation (`AnonHugePages=0`).
  - Zero-redundancy metadata fast paths for `mkdir`, 0-byte `create`/`unlink`, same-dir `rename`, `READDIRPLUS`, and cold stub `ctime`-cached lookups.

### Fixed

- **Security Hardening, Concurrency & Robustness Audit** ([#7](https://github.com/scclabs/arcio/pull/7), [#9](https://github.com/scclabs/arcio/pull/9), [#12](https://github.com/scclabs/arcio/pull/12), [#13](https://github.com/scclabs/arcio/pull/13)):
  - Hardened multi-tenant boundaries: blocked device node `mknod` (`EPERM`), enforced xattr namespace whitelist, stripped unprivileged SUID/SGID, prevented symlink escape across confined volume paths, eliminated raw secret CLI flags, and authenticated internal gRPC & handoff sockets.
  - Resolved quota drift across hardlinks, symlink unlinks, open-unlinked `ftruncate`, `copy_file_range`, and reconcile epoch advances.
  - Fixed `op_setattr` dirty writebuf flush before `utimens`/`chmod` (fixing `cp -p`/`tar -xf` mtime & size visibility), allowed `RENAME_NOREPLACE` across `/.trash` for O(1) `mv` restore, fixed `op_fsync` `keep_box` FD release and `-EBADF` handling, and eliminated Rust 1.100 deprecated atomic/clippy warnings ([#15](https://github.com/scclabs/arcio/pull/15)).

### Release Artifacts

- **Container Images (`linux/amd64`)**: `ghcr.io/scclabs/arcio:0.1.0` (`v0.1.0`, `latest`) & `mir.blsc.cn/scclabs/arcio:0.1.0`
- **Helm Chart (OCI)**: `oci://ghcr.io/scclabs/charts/arcio:0.1.0` (`arcio-0.1.0.tgz`)
- **Static Linux Binaries**: `arcio-v0.1.0-linux-amd64.tar.gz` (`arcd`, `arcctl`) + `SHA256SUMS`

[v0.2.0]: https://github.com/scclabs/arcio/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/scclabs/arcio/releases/tag/v0.1.0
