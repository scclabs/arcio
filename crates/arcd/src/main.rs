use anyhow::Result;
use arcio_csi::controller::{run_controller, ControllerConfig};
use arcio_csi::node::{run_node, NodeConfig};
use arcio_s3::{S3Client, S3Config};
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "arcd", version, about = "ArcIO Zero-DB Hybrid-Flash CSI Filesystem Daemon")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Args, Clone)]
struct S3Args {
    #[arg(long, env = "ARCIO_S3_ENDPOINT", default_value = "")]
    s3_endpoint: String,
    #[arg(long, env = "ARCIO_S3_BUCKET", default_value = "")]
    s3_bucket: String,
    #[arg(long, env = "ARCIO_S3_PREFIX", default_value = "arcio/")]
    s3_prefix: String,
    #[arg(long, env = "ARCIO_S3_REGION", default_value = "us-east-1")]
    s3_region: String,
    /// Optional path to file containing S3 secret key (preferred over env when mounted as K8s Secret volume).
    /// Raw secret keys are intentionally NOT accepted via CLI flags to avoid `/proc/<pid>/cmdline` exposure.
    #[arg(long)]
    s3_secret_key_file: Option<PathBuf>,
    #[arg(
        long,
        env = "ARCIO_S3_PATH_STYLE",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    s3_path_style: bool,
    /// Optional path to custom CA certificate PEM file for enterprise S3 endpoints
    #[arg(long, env = "ARCIO_S3_CA_CERT_FILE")]
    s3_ca_cert_file: Option<PathBuf>,
}

impl S3Args {
    fn build_client(&self) -> Result<Option<Arc<S3Client>>> {
        let endpoint = self.s3_endpoint.trim();
        let bucket = self.s3_bucket.trim();
        if endpoint.is_empty() && bucket.is_empty() {
            tracing::info!("S3 not configured; running in pure all-flash governance mode");
            return Ok(None);
        }
        if endpoint.is_empty() || bucket.is_empty() {
            anyhow::bail!(
                "partial S3 configuration: both ARCIO_S3_ENDPOINT and ARCIO_S3_BUCKET must be set (endpoint={:?}, bucket={:?})",
                endpoint,
                bucket
            );
        }
        let prefix = self.s3_prefix.trim().to_string();
        let region_trimmed = self.s3_region.trim();
        let region = if region_trimmed.is_empty() {
            "us-east-1".to_string()
        } else {
            region_trimmed.to_string()
        };
        let access_key = std::env::var("ARCIO_S3_ACCESS_KEY")
            .unwrap_or_default()
            .trim()
            .to_string();
        let secret_key = if let Some(ref f) = self.s3_secret_key_file {
            std::fs::read_to_string(f)?.trim().to_string()
        } else {
            std::env::var("ARCIO_S3_SECRET_KEY")
                .unwrap_or_default()
                .trim()
                .to_string()
        };
        let ca_cert_pem = if let Some(ref f) = self.s3_ca_cert_file {
            Some(std::fs::read_to_string(f)?)
        } else {
            std::env::var("ARCIO_S3_CA_CERT_PEM")
                .ok()
                .filter(|s| !s.trim().is_empty())
        };
        let cfg = S3Config {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            prefix,
            region,
            access_key,
            secret_key,
            force_path_style: self.s3_path_style,
            ca_cert_pem,
            ..Default::default()
        };
        tracing::info!(
            endpoint = %cfg.endpoint,
            bucket = %cfg.bucket,
            prefix = %cfg.prefix,
            "initialized S3 cold tier client"
        );
        Ok(Some(Arc::new(S3Client::new(cfg)?)))
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run CSI Controller & Star Slot Aggregator / GC
    Controller {
        #[arg(long, env = "CSI_ENDPOINT", default_value = "unix:///csi/csi.sock")]
        endpoint: String,
        #[arg(long, env = "ARCIO_INTERNAL_ADDR", default_value = "0.0.0.0:9107")]
        internal_addr: String,
        #[arg(long, env = "ARCIO_METRICS_ADDR", default_value = "0.0.0.0:9108")]
        metrics_addr: String,
        #[arg(long, env = "ARCIO_FLASH_ROOT", default_value = "/mnt/flash")]
        flash_root: PathBuf,
        #[arg(long, env = "POD_NAMESPACE", default_value = "arcio-system")]
        namespace: String,
        #[arg(long, env = "POD_NAME", default_value = "arcio-controller-0")]
        pod_name: String,
        #[arg(long, env = "POD_IP", default_value = "")]
        pod_ip: String,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Run CSI Node DaemonSet & Single-Process Multi-PVC FUSE Engine
    Node {
        #[arg(long, env = "CSI_ENDPOINT", default_value = "unix:///csi/csi.sock")]
        endpoint: String,
        #[arg(long, env = "NODE_NAME", default_value = "localhost")]
        node_name: String,
        #[arg(long, env = "ARCIO_METRICS_ADDR", default_value = "0.0.0.0:9108")]
        metrics_addr: String,
        #[arg(long, env = "ARCIO_DEBUG_ADDR", default_value = "127.0.0.1:9109")]
        debug_addr: String,
        #[arg(
            long,
            env = "ARCIO_CONTROLLER_ADDR",
            default_value = "arcio-controller.arcio-system.svc:9107"
        )]
        controller_addr: String,
        #[arg(long, env = "ARCIO_FLASH_ROOT", default_value = "/mnt/flash")]
        flash_root: PathBuf,
        #[arg(long, env = "ARCIO_KUBELET_DIR", default_value = "/var/lib/kubelet")]
        kubelet_dir: PathBuf,
        #[arg(
            long,
            env = "ARCIO_HANDOFF_SOCK",
            default_value = "/run/arcio/handoff.sock"
        )]
        handoff_sock: PathBuf,
        #[arg(long, env = "ARCIO_FUSE_WORKERS", default_value_t = 16)]
        fuse_workers: usize,
        #[arg(long, env = "ARCIO_RAM_CACHE_MB", default_value_t = 1024)]
        ram_cache_mb: usize,
        #[arg(long, env = "ARCIO_NVME_L2_DIR")]
        nvme_l2_dir: Option<PathBuf>,
        #[arg(long, env = "ARCIO_NVME_L2_GB", default_value_t = 20)]
        nvme_l2_gb: u64,
        /// Enable userspace write-behind buffer (set false for strict zero-loss on daemon SIGKILL/OOM)
        #[arg(
            long,
            env = "ARCIO_WRITEBUF_ENABLED",
            default_value_t = true,
            action = clap::ArgAction::Set
        )]
        writebuf_enabled: bool,
        #[command(flatten)]
        s3: S3Args,
    },
}

fn read_secret_env(var: &str) -> Option<String> {
    std::env::var(var)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let internal_token = read_secret_env("ARCIO_INTERNAL_TOKEN");
    let handoff_token = read_secret_env("ARCIO_HANDOFF_TOKEN");

    match cli.cmd {
        Command::Controller {
            endpoint,
            internal_addr,
            metrics_addr,
            flash_root,
            namespace,
            pod_name,
            pod_ip,
            s3,
        } => {
            let s3_client = s3.build_client()?;
            let advertise_addr = {
                let ip_str = pod_ip.trim();
                let port = internal_addr
                    .parse::<std::net::SocketAddr>()
                    .map(|a| a.port())
                    .unwrap_or(9107);
                ip_str
                    .parse::<std::net::IpAddr>()
                    .ok()
                    .map(|ip| std::net::SocketAddr::new(ip, port).to_string())
            };
            run_controller(ControllerConfig {
                endpoint,
                internal_addr,
                metrics_addr,
                flash_root,
                namespace,
                pod_name,
                advertise_addr,
                internal_token,
                s3: s3_client,
            })
            .await
        }
        Command::Node {
            endpoint,
            node_name,
            metrics_addr,
            debug_addr,
            controller_addr,
            flash_root,
            kubelet_dir,
            handoff_sock,
            fuse_workers,
            ram_cache_mb,
            nvme_l2_dir,
            nvme_l2_gb,
            writebuf_enabled,
            s3,
        } => {
            let s3_client = s3.build_client()?;
            run_node(NodeConfig {
                endpoint,
                node_name,
                metrics_addr,
                debug_addr,
                controller_internal_addr: controller_addr,
                internal_token,
                handoff_token,
                flash_root,
                kubelet_dir,
                handoff_sock,
                worker_threads: fuse_workers.max(1),
                ram_cache_mb,
                nvme_l2_dir,
                nvme_l2_gb,
                writebuf_enabled,
                s3: s3_client,
            })
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_exposes_package_version() {
        use clap::CommandFactory;
        assert_eq!(Cli::command().get_version(), Some(env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn test_cli_rejects_raw_s3_secret_flags_and_defaults_debug_loopback() {
        // Raw secret CLI flags must be rejected to prevent /proc/<pid>/cmdline exposure
        assert!(Cli::try_parse_from(["arcd", "node", "--s3-secret-key", "leaked"]).is_err());
        assert!(Cli::try_parse_from(["arcd", "controller", "--s3-access-key", "leaked"]).is_err());

        // Node debug endpoint must default to loopback 127.0.0.1:9109 and accept --s3-path-style=false
        let parsed = Cli::try_parse_from([
            "arcd",
            "node",
            "--s3-path-style",
            "false",
            "--kubelet-dir",
            "/data/kubelet",
            "--writebuf-enabled",
            "false",
        ])
        .unwrap();
        match parsed.cmd {
            Command::Node {
                debug_addr,
                kubelet_dir,
                writebuf_enabled,
                s3,
                ..
            } => {
                assert_eq!(debug_addr, "127.0.0.1:9109");
                assert_eq!(kubelet_dir, PathBuf::from("/data/kubelet"));
                assert!(!writebuf_enabled);
                assert!(!s3.s3_path_style);
                assert!(s3.build_client().unwrap().is_none());
            }
            _ => panic!("expected Node subcommand"),
        }

        // Partial S3 configuration (endpoint without bucket) MUST fail fast
        let partial = S3Args {
            s3_endpoint: "https://s3.example.com".into(),
            s3_bucket: "  ".into(),
            s3_prefix: "arcio/".into(),
            s3_region: "".into(),
            s3_secret_key_file: None,
            s3_path_style: true,
            s3_ca_cert_file: None,
        };
        assert!(partial.build_client().is_err());
    }
}
