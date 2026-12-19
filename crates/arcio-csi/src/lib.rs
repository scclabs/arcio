// `tonic::Status` is the trait-mandated gRPC error type (176B in tonic 0.12) across both
// generated protobuf clients/servers and CSI/internal RPC handlers.
#![allow(clippy::result_large_err)]

pub mod csi_proto {
    tonic::include_proto!("csi.v1");
}

pub mod arcio_proto {
    tonic::include_proto!("arcio.internal.v1");
}

pub mod controller;
pub mod metrics;
pub mod node;
pub mod tiering;

pub const DRIVER_NAME: &str = "csi.arcio.io";
pub const DRIVER_VERSION: &str = env!("CARGO_PKG_VERSION");
