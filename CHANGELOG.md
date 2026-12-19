# Changelog

All notable changes to `arcio` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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

[v0.1.0]: https://github.com/scclabs/arcio/releases/tag/v0.1.0
