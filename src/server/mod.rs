use crate::protocol::*;
use std::{net::SocketAddrV4, path::PathBuf, time::Duration};
// NOTE: You can import functions from `std` and utility crates such as `libc`, `nix`, etc.
// Adding external dependencies is allowed as long as those dependencies don't implement a
// significant part of the project's functionality. For example, using an async runtime such as
// `tokio` is explicitly not allowed.

mod latency;

#[derive(Debug, Clone, clap::ValueEnum)]
pub enum Serve {
    LatencySlo,
    ThroughputSlo,
    MixedSlo,
}

impl Serve {
    pub fn serve(
        self,
        server_addr: SocketAddrV4,
        runtime_hint: Duration,
        path: PathBuf,
    ) -> Result<(), anyhow::Error> {
        match self {
            Self::LatencySlo => {
                latency::serve(server_addr, runtime_hint, path)
            }
            Self::ThroughputSlo | Self::MixedSlo => {
                todo!("Throughput and Mixed SLO implementations not yet complete");
            }
        }
    }
}
