use clap::Parser;
use kvonset::server;
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    time::Duration,
};

#[derive(Parser, Debug)]
#[command(version, about, long_about=None)]
pub struct Args {
    #[arg(long, help = "Hint for how long we expect the clients will run for")]
    runtime_secs: u64,

    #[arg(long, help = "Port to listen on.")]
    port: u16,

    #[arg(long, help = "Performance SLO to target.")]
    target: server::Serve,

    #[arg(long, help = "Directory to write any output logs to")]
    outdir: PathBuf,
}

fn main() -> Result<(), anyhow::Error> {
    let args = Args::parse();
    let server_addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, args.port);
    let runtime = Duration::from_secs(args.runtime_secs);
    let path = args.outdir.clone();
    println!(
        "listening at {:?} expected run time {:?}",
        server_addr, runtime
    );

    args.target.serve(server_addr, runtime, path)
}
