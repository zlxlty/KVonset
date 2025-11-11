//! Client-side logic for KVonset.
//!
//! NOTE (students): It shouldn't be necessary to modify this file.

use crate::protocol::{ClientRequest, ServerResponse};
use anyhow::{anyhow, Context};
use minstant::Instant;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_distr::Zipf;
use rand_distr::{Distribution, Exp, StandardGeometric};
use std::{
    io::{Read, Write},
    net::{SocketAddrV4, TcpStream},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};

/// Global counters for tracking offered vs achieved load (in keys, not requests)
static OFFERED_KEYS: AtomicU64 = AtomicU64::new(0);
static ACHIEVED_KEYS: AtomicU64 = AtomicU64::new(0);

/// Results for the whole experiment.
pub struct ExperimentStats {
    /// One entry in the Vec per connection we generated.
    pub conns: Vec<ConnStats>,
    /// The peak number of concurrent connections at a time.
    pub max_concurrent_conns: usize,
    pub runtime: Duration,
    /// Total keys offered (attempted)
    pub offered_keys: u64,
    /// Total keys achieved (successfully completed)
    pub achieved_keys: u64,
}

pub struct ConnStats {
    /// Time the connection started (duration since experiment start)
    pub start_time: Duration,

    /// Duration of this connection
    pub duration: Duration,

    /// Status of each request in the connection.
    ///
    /// Remember there are a variable number of requests per connection.
    pub requests: Vec<RequestStat>,

    /// Number of requests the connection expected to send when it started.
    pub expected_request_count: u64,

    /// If a connection operation returned an error and the connection exited, this is that error.
    pub error: Option<anyhow::Error>,
}

pub struct RequestStat {
    pub response: ServerResponse,

    /// Time request ended relative to global start time
    pub request_end: Duration,

    /// Time we sent the request -> time we got the server's response.
    pub duration: Duration,
}

/// Send `req` and return its corresponding `ServerResponse`.
/// `buf` is a scratchpad you can use reuse allocations. It will be empty (length = 0), but with unspecified capacity.
fn do_one_request(
    conn: &mut TcpStream,
    req: ClientRequest,
    buf: &mut Vec<u8>,
) -> Result<ServerResponse, anyhow::Error> {
    // Count keys in the request (offered load)
    let offered_keys = match &req {
        ClientRequest::Ping => 0,
        ClientRequest::Mput(pairs) => pairs.len() as u64,
        ClientRequest::Mget(keys) => keys.len() as u64,
    };
    OFFERED_KEYS.fetch_add(offered_keys, SeqCst);

    // Serialize the request into the buffer
    req.serialize_into(&mut *buf)?;

    // Send length prefix (4 bytes, big-endian u32) followed by the serialized data
    let len = buf.len() as u32;
    conn.write_all(&len.to_be_bytes())?;
    conn.write_all(buf)?;

    // Read the response length prefix
    let mut len_buf = [0u8; 4];
    conn.read_exact(&mut len_buf)?;
    let response_len = u32::from_be_bytes(len_buf) as usize;

    // Read the full response
    buf.clear();
    buf.resize(response_len, 0);
    conn.read_exact(buf)?;

    // Deserialize and return the response
    let response = ServerResponse::deserialize(buf)?;

    // Count keys in the response (achieved load)
    let achieved_keys = match &response {
        ServerResponse::Ping => 0,
        ServerResponse::MputOk(count) => *count as u64,
        ServerResponse::Mget(pairs) => pairs.len() as u64,
    };
    ACHIEVED_KEYS.fetch_add(achieved_keys, SeqCst);

    Ok(response)
}

/// Implement partially_open_loop request generation.
///
/// On average, every `arrival` time, a new client connection will arrive. It
/// will generate a number of requests corresponding to a Geometric(0.5)
/// distribution; this is the same as sending as many requests as a fair coin
/// lands heads in a row.
///
/// After `runtime` has elapsed, stop sending requests and report our results.
pub fn partially_open_loop(
    arrival: Duration,
    runtime: Duration,
    seed: u64,
    addr: SocketAddrV4,
) -> Result<ExperimentStats, anyhow::Error> {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(seed);

    warmup_puts(addr, &mut rng).context("warmup_puts")?;

    let lambda = 1. / arrival.as_micros() as f64;

    // Unwrap ok here since we know lambda is > 0 and not nan
    let exp_distr = Exp::new(lambda).unwrap();

    // The next arrival is drawn from the exponential distribution. Use nanos here ( * 1000. )
    // because result could be less than 1.0us.
    fn draw_next_arrival(
        exp_distr: &Exp<f64>,
        rng: &mut rand_chacha::ChaCha8Rng,
    ) -> Duration {
        let d_nanos = (exp_distr.sample(rng) * 1000.) as u64;
        Duration::from_nanos(d_nanos)
    }

    // Use channels to receive results from client threads allowing us to
    // release thread resources when they exit
    let (tx, rx) = mpsc::channel();

    let request_builder = Arc::new(RequestBuilder::new());

    let global_start_time = Instant::now();
    let mut excess_duration = arrival;
    let mut last_arrival = global_start_time;
    let mut next_arrival = draw_next_arrival(&exp_distr, &mut rng);

    let active_clients = Arc::new(AtomicUsize::new(0));
    let mut max_clients = 0;

    while global_start_time.elapsed() < runtime {
        while excess_duration >= next_arrival {
            let active = active_clients.load(SeqCst);
            max_clients = max_clients.max(active);

            // We allow a maximum of 10000 threads active due to resource limiations.
            if active >= 10000 {
                return Err(anyhow!("Maximum number of concurrent connections exceeded. This is almost certainly a bug in your code."));
            }

            excess_duration -= next_arrival;

            let active_clients = active_clients.clone();
            let tx = tx.clone();
            let request_builder = request_builder.clone();
            last_arrival = Instant::now();

            let client_runtime =
                runtime.saturating_sub(global_start_time.elapsed());

            if client_runtime > Duration::from_secs(0) {
                let conn_rng =
                    rand_chacha::ChaCha8Rng::seed_from_u64(rng.random());
                thread::spawn(move || {
                    // Run the client only if there is still time to
                    active_clients.fetch_add(1, SeqCst);
                    client_worker(
                        addr,
                        global_start_time,
                        client_runtime,
                        request_builder,
                        conn_rng,
                        tx,
                    );
                    active_clients.fetch_sub(1, SeqCst);
                });
            }
            next_arrival = draw_next_arrival(&exp_distr, &mut rng);
        }

        while last_arrival.elapsed() < next_arrival {
            // don't spin: we don't want to starve the threads we spawned.
            thread::yield_now();
        }

        excess_duration += last_arrival.elapsed().saturating_sub(next_arrival);
    }

    // Need to drop tx here so that rx will end
    drop(tx);

    let mut conns = rx.into_iter().collect::<Vec<_>>();

    // Calculate how long the evaluation actually took
    let mut end_duration = Duration::from_secs(0);
    for conn in &mut conns {
        // Filter for requests that finished within the runtime
        let mut requests = Vec::new();
        for req in conn.requests.drain(..) {
            if req.request_end < runtime {
                end_duration = end_duration.max(req.request_end);
                requests.push(req);
            }
        }
        conn.requests = requests;
    }

    // Read the final offered/achieved key counts
    let offered = OFFERED_KEYS.load(SeqCst);
    let achieved = ACHIEVED_KEYS.load(SeqCst);

    Ok(ExperimentStats {
        conns,
        max_concurrent_conns: max_clients,
        runtime: end_duration,
        offered_keys: offered,
        achieved_keys: achieved,
    })
}

fn client_worker(
    addr: SocketAddrV4,
    global_start_time: Instant,
    runtime: Duration,
    request_builder: Arc<RequestBuilder>,
    mut rng: impl Rng,
    tx: mpsc::Sender<ConnStats>,
) {
    // Relying on Instant here is OK because RDTSC is a global,
    // cpu-synchronized, (on my version of linux, intel CPU)
    let thread_start_time = Instant::now();

    let num_requests: u64 = StandardGeometric.sample(&mut rng) + 1;
    let requests = Vec::new();

    let mut stats = ConnStats {
        start_time: thread_start_time - global_start_time,
        duration: thread_start_time.elapsed(),
        requests,
        expected_request_count: num_requests,
        error: None,
    };

    let mut stream = match TcpStream::connect(addr)
        .with_context(|| format!("connect to {:?}", addr))
    {
        Ok(x) => x,
        Err(e) => {
            stats.error = Some(e);
            tx.send(stats).unwrap();
            return;
        }
    };

    let mut buf = Vec::new();
    for _ in 0..num_requests {
        let req = request_builder.gen_request(&mut rng);
        let request_start = Instant::now();

        buf.clear();
        let resp = match do_one_request(&mut stream, req, &mut buf) {
            Ok(r) => r,
            Err(err) => {
                stats.error = Some(err);
                break;
            }
        };

        if thread_start_time.elapsed() > runtime {
            break;
        }

        // pretend we actually care about those key:value pairs we just got
        std::hint::black_box(&resp);

        let request_end = global_start_time.elapsed();
        stats.requests.push(RequestStat {
            response: resp,
            request_end,
            duration: request_start.elapsed(),
        });
    }

    stats.duration = thread_start_time.elapsed();
    tx.send(stats).unwrap();
}

/// NOTE (students): Changing this implementation will change the workload. Don't do this.
pub struct RequestBuilder {
    distr: Zipf<f64>,
}

impl RequestBuilder {
    pub fn new() -> Self {
        Self {
            distr: Zipf::new(1024.0, 1.)
                .expect("unable to initialize Zipf distribution"),
        }
    }

    /// Make a `ClientRequest`.
    ///
    /// The workload is for a keyspace of size 1024. We generate [1, 128] items per request.
    /// Each request has a 12.5% chance of being an MPUT, and is otherwise an MGET.  Each key
    /// in a request is Zipf distributed in the keyspace.
    ///
    pub fn gen_request(&self, rng: &mut impl Rng) -> ClientRequest {
        let rand: u16 = rng.random();

        // high 7 bits -> 0..128 items (at least 1)
        let items = ((rand & 0xfe00) >> 9).max(1);

        // zipf distribution on keys.
        // bottom 9 bits for put vs get.
        // 64 / 512 = 12.5% puts.
        if rand & 0x1ff < 64 {
            ClientRequest::Mput(
                (0..items)
                    .map(|_| {
                        let key = rng.sample(self.distr) as u16;
                        let v = rand as u64;
                        let val: u64 = v | v << 2 | v << 4 | v << 6;
                        (key, val.to_be_bytes())
                    })
                    .collect(),
            )
        } else {
            ClientRequest::Mget(
                (0..items).map(|_| rng.sample(self.distr) as _).collect(),
            )
        }
    }
}

// do puts on keys 0..1024
fn warmup_puts(
    addr: SocketAddrV4,
    rng: &mut impl Rng,
) -> Result<(), anyhow::Error> {
    let mut cn = TcpStream::connect(addr)
        .with_context(|| format!("connect to {:?}", addr))?;

    let mut buf = Vec::new();
    // 32 requests with 32 keys each: 1024 keys
    for i in 0..32 {
        let req = ClientRequest::Mput(
            (i * 32..(i + 1) * 32).map(|i| (i, rng.random())).collect(),
        );

        buf.clear();
        match do_one_request(&mut cn, req, &mut buf)? {
            ServerResponse::MputOk(num_items) if num_items == 32 => (),
            ServerResponse::MputOk(num_items) => {
                return Err(anyhow!(
                    "Wrong number of keys: expected 32, got {num_items}"
                ))
            }
            r => {
                return Err(anyhow!(
                    "Wrong response: expected MputOk, got {:?}",
                    r
                ))
            }
        }
    }

    Ok(())
}
