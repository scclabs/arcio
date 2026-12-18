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
