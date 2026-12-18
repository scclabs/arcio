use anyhow::Result;
use arcio_csi::controller::{run_controller, ControllerConfig};
use arcio_csi::node::{run_node, NodeConfig};
use arcio_s3::{S3Client, S3Config};
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "arcd", about = "ArcIO Zero-DB Hybrid-Flash CSI Filesystem Daemon")]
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
    #[arg(long, env = "ARCIO_S3_PATH_STYLE", default_value_t = true)]
    s3_path_style: bool,
    /// Optional path to custom CA certificate PEM file for enterprise S3 endpoints
    #[arg(long, env = "ARCIO_S3_CA_CERT_FILE")]
    s3_ca_cert_file: Option<PathBuf>,
}

impl S3Args {
    fn build_client(&self) -> Result<Option<Arc<S3Client>>> {
        if self.s3_endpoint.is_empty() || self.s3_bucket.is_empty() {
            tracing::info!("S3 not configured; running in pure all-flash governance mode");
            return Ok(None);
        }
        let access_key = std::env::var("ARCIO_S3_ACCESS_KEY").unwrap_or_default();
        let secret_key = if let Some(ref f) = self.s3_secret_key_file {
            std::fs::read_to_string(f)?.trim().to_string()
        } else {
            std::env::var("ARCIO_S3_SECRET_KEY").unwrap_or_default()
        };
        let ca_cert_pem = if let Some(ref f) = self.s3_ca_cert_file {
            Some(std::fs::read_to_string(f)?)
        } else {
            std::env::var("ARCIO_S3_CA_CERT_PEM")
                .ok()
                .filter(|s| !s.trim().is_empty())
        };
        let cfg = S3Config {
            endpoint: self.s3_endpoint.clone(),
            bucket: self.s3_bucket.clone(),
            prefix: self.s3_prefix.clone(),
            region: self.s3_region.clone(),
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
            s3,
        } => {
            let s3_client = s3.build_client()?;
            run_controller(ControllerConfig {
                endpoint,
                internal_addr,
                metrics_addr,
                flash_root,
                namespace,
                pod_name,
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
            handoff_sock,
            fuse_workers,
            ram_cache_mb,
            nvme_l2_dir,
            nvme_l2_gb,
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
                handoff_sock,
                worker_threads: fuse_workers,
                ram_cache_mb,
                nvme_l2_dir,
                nvme_l2_gb,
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
    fn test_cli_rejects_raw_s3_secret_flags_and_defaults_debug_loopback() {
        // Raw secret CLI flags must be rejected to prevent /proc/<pid>/cmdline exposure
        assert!(Cli::try_parse_from(["arcd", "node", "--s3-secret-key", "leaked"]).is_err());
        assert!(Cli::try_parse_from(["arcd", "controller", "--s3-access-key", "leaked"]).is_err());

        // Node debug endpoint must default to loopback 127.0.0.1:9109
        let parsed = Cli::try_parse_from(["arcd", "node"]).unwrap();
        match parsed.cmd {
            Command::Node { debug_addr, .. } => {
                assert_eq!(debug_addr, "127.0.0.1:9109");
            }
            _ => panic!("expected Node subcommand"),
        }
    }
}
