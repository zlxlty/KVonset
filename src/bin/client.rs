use anyhow::Context;
use clap::*;
use std::io::Write;
use std::{
    f64::consts::LN_2, net::SocketAddrV4, path::PathBuf, time::Duration,
};

use kvonset::{
    client::{partially_open_loop, ExperimentStats},
    protocol::ServerResponse,
};

#[derive(Parser, Debug)]
#[command(version, about, long_about=None)]
pub struct Args {
    #[arg(long, help = "How long to run an experiment for.")]
    runtime_secs: u64,

    #[arg(long, help = "Server address to connect to.")]
    addr: SocketAddrV4,

    #[arg(long, help = "Connection inter-arrival time.")]
    interarrival_us: u64,

    #[arg(
        long,
        default_value = "12345678987654321",
        help = "Seed for the request generator's RNG."
    )]
    seed: u64,

    #[arg(long, help = "Directory to write any output logs to")]
    outdir: PathBuf,
}

fn main() -> Result<(), anyhow::Error> {
    let args = Args::parse();
    let server_addr = args.addr;
    let runtime = Duration::from_secs(args.runtime_secs);
    let arrival = Duration::from_micros(args.interarrival_us);

    println!(
        "connect to: {server_addr} runtime: {:?} interarrival {:?} seed: {}",
        runtime, arrival, args.seed
    );

    let client_stats =
        partially_open_loop(arrival, runtime, args.seed, server_addr)?;
    output_client_stats(client_stats, runtime, arrival, args.outdir)
}

/// Given the experiment's results, print out whatever debugging/instrumentation statistics you
/// want.
///
/// See [`ExperimentStats`] for the data the [`partially_open_loop`] returns.
// TODO: Students may modify this function to output their request latency and throughput.
fn output_client_stats(
    ExperimentStats {
        mut conns,
        max_concurrent_conns,
        runtime,
        offered_keys,
        achieved_keys,
    }: ExperimentStats,
    attempted_runtime: Duration,
    attempted_arrival: Duration,
    output_dir: PathBuf,
) -> Result<(), anyhow::Error> {
    // Start time for client stats is duration since global start time. Convert
    // to nanos and then sort since thread work can start in different order
    // from when we initialize them.
    let mut arrivals: Vec<_> = conns.iter().map(|x| x.start_time).collect();
    arrivals.sort();

    let mut intervals = Vec::new();
    for pair in arrivals.windows(2) {
        let interval = pair[1] - pair[0];
        intervals.push(interval);
    }
    intervals.sort();

    // Calculate mean and median arrival interval, and deviation from attempted
    // arrival
    fn deviation(x: f64, denom: Duration) -> f64 {
        let denom_secs = denom.as_secs_f64();
        let num = (x - denom_secs).abs();
        (num / denom_secs) * 100.
    }

    let sum = intervals.iter().sum::<Duration>();
    let mean_arrival =
        Duration::from_secs_f64(sum.as_secs_f64() / intervals.len() as f64);
    let median_arrival = intervals[intervals.len() / 2];
    let expected_median =
        Duration::from_secs_f64(attempted_arrival.as_secs_f64() * LN_2);
    let deviation_mean =
        deviation(mean_arrival.as_secs_f64(), attempted_arrival);
    let deviation_median =
        deviation(median_arrival.as_secs_f64(), expected_median);

    println!("Number of Connections: {}", arrivals.len());
    println!("Max concurrent clients: {max_concurrent_conns}");
    println!("Attempted Runtime: {:?}", attempted_runtime);
    println!("Actual Runtime (s): {:?}", runtime);
    println!(
        "Attempted mean arrival: {:?} (expected median {:?})",
        attempted_arrival, expected_median
    );
    println!("Interarrivals (abs. deviation from attempted %):");
    println!("  Mean: {:?} {:.2}%", mean_arrival, deviation_mean);
    println!("  Median: {:?} {:.2}%", median_arrival, deviation_median);

    // write out request latencies
    let mut f = std::fs::File::create(output_dir.join("requests.csv"))
        .context("open output csv file")?;
    writeln!(&mut f, "conn_id,conn_start_us,conn_duration_us,req_id,req_latency_us,req_work,req_amount")?;

    let len = conns.len();
    let mut expected = Vec::new();
    let mut counts = Vec::new();
    let mut durations = Vec::new();
    let mut req_count = 0;
    let mut keys_count = 0;
    let mut medians = Vec::new();
    let mut p99s = Vec::new();
    for (conn_idx, c) in conns.iter_mut().enumerate() {
        if let Some(ref err) = c.error {
            eprintln!("connection {conn_idx} errored ({}/{} requests completed): {:#}", c.requests.len(), c.expected_request_count, err);
        }

        expected.push(c.expected_request_count);
        let l = c.requests.len();
        counts.push(l);
        req_count += l;
        durations.push(c.duration);

        let conn_start_us = c.start_time.as_micros();
        let conn_duration_us = c.duration.as_micros();

        for (req_idx, req) in c.requests.iter().enumerate() {
            match req.response {
                ServerResponse::MputOk(num) => {
                    writeln!(
                        &mut f,
                        "{conn_idx},{conn_start_us},{conn_duration_us},{req_idx},{},mput,{num}",
                        req.duration.as_micros()
                    )?;
                    keys_count += num as u64;
                }
                ServerResponse::Ping => {
                    writeln!(
                        &mut f,
                        "{conn_idx},{conn_start_us},{conn_duration_us},{req_idx},{},ping,1",
                        req.duration.as_micros()
                    )?;
                }
                ServerResponse::Mget(ref keys) => {
                    writeln!(
                        &mut f,
                        "{conn_idx},{conn_start_us},{conn_duration_us},{req_idx},{},mget,{}",
                        req.duration.as_micros(),
                        keys.len()
                    )?;
                    keys_count += keys.len() as u64;
                }
            }
        }

        c.requests.sort_by_key(|x| x.duration);
        if l > 0 {
            medians.push(c.requests[l / 2].duration);
            p99s.push(
                c.requests[(l as f64 * 0.99 as f64).floor() as usize].duration,
            );
        }
    }

    expected.sort();
    counts.sort();
    durations.sort();
    medians.sort();
    p99s.sort();

    let median = len / 2;
    let max = len - 1;
    println!(
        "Median connection requests: {} (expected {})",
        counts[median], expected[median]
    );
    println!(
        "Max connection requests: {} (expected {})",
        counts[max], expected[max]
    );
    println!("Median conn duration: {:?}", durations[median]);
    println!("Max conn duration: {:?}", durations[max]);
    println!("Total request count: {}", req_count);
    println!(
        "Requests per second: {:.2}",
        req_count as f64 / runtime.as_secs_f64()
    );

    println!("Total keys count: {}", keys_count);
    println!(
        "Keys per second: {:.2}",
        keys_count as f64 / runtime.as_secs_f64()
    );

    println!("p50 request latency: {:?}", medians[medians.len() / 2]);
    println!("p99 request latency: {:?}", p99s[p99s.len() / 2]);

    // Display offered vs achieved load statistics (in keys/second)
    println!("\n=== Offered vs Achieved Load (Keys) ===");
    println!("Offered keys:  {}", offered_keys);
    println!("Achieved keys: {}", achieved_keys);
    println!("Offered keys/sec:  {:.2}", offered_keys as f64 / runtime.as_secs_f64());
    println!("Achieved keys/sec: {:.2}", achieved_keys as f64 / runtime.as_secs_f64());

    let achieved_pct = if offered_keys > 0 {
        (achieved_keys as f64 / offered_keys as f64) * 100.0
    } else {
        0.0
    };
    println!("Achieved %: {:.2}%", achieved_pct);

    if achieved_pct >= 99.9 {
        println!("✓ SUCCESS: Achieved ≥ 99.9% of offered load");
    } else {
        println!("✗ FAILED: Achieved < 99.9% of offered load (target: ≥99.9%)");
    }

    Ok(())
}
