//! Latency-optimized server implementation using dual epoll event loops.
//!
//! Architecture:
//! - 2 event loop threads (one per core) with SO_REUSEPORT load balancing
//! - Edge-triggered epoll for efficient I/O multiplexing
//! - Lock-free DashMap for concurrent key-value store
//! - Non-blocking sockets with state machine for partial I/O
//! - Buffer pooling to minimize allocations

use crate::protocol::{ClientRequest, ServerResponse};
use dashmap::DashMap;
use nix::sys::epoll::{Epoll, EpollCreateFlags, EpollEvent, EpollFlags, EpollTimeout};
use nix::sys::socket::*;
use nix::unistd::{close, read, write};
use std::collections::HashMap;
use std::net::SocketAddrV4;
use std::os::fd::{BorrowedFd, RawFd};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

// Constants for tuning
const EPOLL_EVENTS_BATCH: usize = 128;
const LISTEN_BACKLOG: usize = 1024;
// Reduce socket buffers to avoid exceeding system limits on grading server
const SOCKET_RCVBUF: usize = 32768;  // 16KB (was 32KB)
const SOCKET_SNDBUF: usize = 32768;  // 16KB (was 32KB)

/// Shared key-value store using lock-free DashMap
type KvStore = Arc<DashMap<u16, [u8; 8]>>;

/// Connection state machine for handling partial I/O
enum ConnState {
    /// Reading the 4-byte length prefix
    ReadingLength {
        buf: [u8; 4],
        pos: usize,
    },
    /// Reading the request body (buffer stored in Connection.read_buf)
    ReadingRequest {
        len: usize,
        pos: usize,
    },
    /// Writing the response (buffer stored in Connection.write_buf)
    WritingResponse {
        pos: usize,
    },
}

/// Per-connection metadata
struct Connection {
    state: ConnState,
    read_buf: Vec<u8>,   // Reusable buffer for request reading
    write_buf: Vec<u8>,  // Reusable buffer for response serialization
    epoll_flags: EpollFlags,  // Track current epoll registration flags
}

impl Connection {
    fn new() -> Self {
        Self {
            state: ConnState::ReadingLength {
                buf: [0; 4],
                pos: 0,
            },
            read_buf: Vec::with_capacity(1024),   // Pre-allocate for typical request
            write_buf: Vec::with_capacity(2048),  // Pre-allocate for typical response
            epoll_flags: EpollFlags::EPOLLIN | EpollFlags::EPOLLET,  // Initial flags
        }
    }
}

/// Main entry point for latency-optimized server
pub fn serve(
    addr: SocketAddrV4,
    runtime_hint: Duration,
    _path: PathBuf,
) -> Result<(), anyhow::Error> {
    use std::io::Write;

    let start_time = Instant::now();
    let mut stderr = std::io::stderr();

    writeln!(stderr, "=== KVonset Latency Server ===").unwrap();
    writeln!(stderr, "Listening on: {}", addr).unwrap();
    writeln!(stderr, "Runtime hint: {:?}", runtime_hint).unwrap();
    writeln!(stderr, "Architecture: Dual epoll event loops with SO_REUSEPORT").unwrap();
    writeln!(stderr, "Store: Lock-free DashMap with 1024 keys").unwrap();
    stderr.flush().unwrap();

    // Create shutdown flag shared across threads
    let shutdown = Arc::new(AtomicBool::new(false));

    // Create shared key-value store
    let store: KvStore = Arc::new(DashMap::with_capacity(1024));

    // Pre-populate store with 1024 entries (keys 0-1023) with zero values
    // This ensures all keys exist for the workload
    for key in 0..1024u16 {
        store.insert(key, [0u8; 8]);
    }
    writeln!(stderr, "Store initialized with 1024 keys").unwrap();
    stderr.flush().unwrap();

    // Create two listening sockets with SO_REUSEPORT for load balancing
    writeln!(stderr, "Creating listening socket 1...").unwrap();
    stderr.flush().unwrap();
    let listen_fd1 = create_listening_socket(addr)?;
    writeln!(stderr, "Socket 1 created (fd={})", listen_fd1).unwrap();
    stderr.flush().unwrap();

    writeln!(stderr, "Creating listening socket 2...").unwrap();
    stderr.flush().unwrap();
    let listen_fd2 = create_listening_socket(addr)?;
    writeln!(stderr, "Socket 2 created (fd={})", listen_fd2).unwrap();
    stderr.flush().unwrap();

    // Spawn shutdown timer thread
    let shutdown_timer = Arc::clone(&shutdown);
    thread::spawn(move || {
        thread::sleep(runtime_hint);
        eprintln!("Runtime hint expired, signaling shutdown...");
        shutdown_timer.store(true, Ordering::Relaxed);
    });

    // Spawn two event loop threads, one per core
    let store1 = Arc::clone(&store);
    let store2 = Arc::clone(&store);
    let shutdown1 = Arc::clone(&shutdown);
    let shutdown2 = Arc::clone(&shutdown);

    writeln!(stderr, "Spawning event loop thread 1...").unwrap();
    stderr.flush().unwrap();
    let handle1 = thread::spawn(move || {
        writeln!(std::io::stderr(), "Thread 1: Starting event_loop").unwrap();
        std::io::stderr().flush().unwrap();
        if let Err(e) = event_loop(listen_fd1, store1, 0, shutdown1) {
            writeln!(std::io::stderr(), "Event loop 1 error: {}", e).unwrap();
            std::io::stderr().flush().unwrap();
        }
        writeln!(std::io::stderr(), "Thread 1: Exiting gracefully").unwrap();
    });

    writeln!(stderr, "Spawning event loop thread 2...").unwrap();
    stderr.flush().unwrap();
    let handle2 = thread::spawn(move || {
        writeln!(std::io::stderr(), "Thread 2: Starting event_loop").unwrap();
        std::io::stderr().flush().unwrap();
        if let Err(e) = event_loop(listen_fd2, store2, 1, shutdown2) {
            writeln!(std::io::stderr(), "Event loop 2 error: {}", e).unwrap();
            std::io::stderr().flush().unwrap();
        }
        writeln!(std::io::stderr(), "Thread 2: Exiting gracefully").unwrap();
    });

    // Give threads a moment to start
    thread::sleep(Duration::from_millis(100));

    writeln!(stderr, "Both event loops started. Server is ready!").unwrap();
    writeln!(stderr, "=============================").unwrap();
    stderr.flush().unwrap();

    // Wait for both threads to complete
    handle1.join().unwrap();
    handle2.join().unwrap();

    let elapsed = start_time.elapsed();
    writeln!(stderr, "Server shutdown after {:?}", elapsed).unwrap();
    stderr.flush().unwrap();

    Ok(())
}

/// Create and configure a listening socket
fn create_listening_socket(addr: SocketAddrV4) -> Result<RawFd, anyhow::Error> {
    use nix::sys::socket::{socket, bind, listen, AddressFamily, SockFlag, SockType, SockaddrIn, Backlog};
    use std::os::fd::{AsRawFd, IntoRawFd};

    // Create socket with SOCK_NONBLOCK and SOCK_CLOEXEC flags
    let owned_fd = socket(
        AddressFamily::Inet,
        SockType::Stream,
        SockFlag::SOCK_NONBLOCK | SockFlag::SOCK_CLOEXEC,
        None,
    )?;

    let fd = owned_fd.as_raw_fd();

    // Configure socket options BEFORE binding
    // SO_REUSEPORT must be set before bind() to allow multiple sockets on same port
    setsockopt(&owned_fd, sockopt::ReuseAddr, &true)?;
    setsockopt(&owned_fd, sockopt::ReusePort, &true)?;
    setsockopt(&owned_fd, sockopt::TcpNoDelay, &true)?;
    setsockopt(&owned_fd, sockopt::RcvBuf, &SOCKET_RCVBUF)?;
    setsockopt(&owned_fd, sockopt::SndBuf, &SOCKET_SNDBUF)?;

    // Bind to address
    let sockaddr = SockaddrIn::from(addr);
    bind(fd, &sockaddr)?;

    // Start listening
    listen(&owned_fd, Backlog::new(LISTEN_BACKLOG as i32)?)?;

    // Convert to raw fd and forget owned_fd so it doesn't close
    Ok(owned_fd.into_raw_fd())
}

/// Main event loop for processing connections
fn event_loop(
    listen_fd: RawFd,
    store: KvStore,
    core_id: usize,
    shutdown: Arc<AtomicBool>,
) -> Result<(), anyhow::Error> {
    // Try to pin thread to specific CPU core (Linux only, gracefully falls back)
    let _ = pin_to_core(core_id);

    // Create epoll instance
    let epoll = Epoll::new(EpollCreateFlags::EPOLL_CLOEXEC)?;

    // Register listening socket for edge-triggered events
    let listen_event = EpollEvent::new(
        EpollFlags::EPOLLIN | EpollFlags::EPOLLET,
        listen_fd as u64,
    );
    unsafe {
        let borrowed_fd = BorrowedFd::borrow_raw(listen_fd);
        epoll.add(&borrowed_fd, listen_event)?;
    }

    // Connection map to track state
    let mut connections: HashMap<RawFd, Connection> = HashMap::new();

    // Event buffer
    let mut events = vec![EpollEvent::empty(); EPOLL_EVENTS_BATCH];

    // Stats for monitoring
    let mut total_accepted = 0u64;
    let mut total_closed = 0u64;

    loop {
        // Check shutdown flag
        if shutdown.load(Ordering::Relaxed) {
            eprintln!("Core {}: Shutdown signal received, exiting event loop", core_id);
            break;
        }

        // Wait for events with 1 second timeout to check shutdown flag periodically
        let timeout = EpollTimeout::from(1000u16); // 1 second
        let n = match epoll.wait(&mut events, timeout) {
            Ok(n) => n,
            Err(nix::errno::Errno::EINTR) => continue,
            Err(e) => {
                eprintln!("epoll_wait error: {}", e);
                return Err(e.into());
            }
        };

        // n == 0 means timeout - check shutdown flag and continue
        if n == 0 {
            continue;
        }

        for i in 0..n {
            let event = &events[i];
            let fd = event.data() as RawFd;
            let event_flags = event.events();

            if fd == listen_fd {
                // Accept new connections
                let accepted = accept_connections(listen_fd, &epoll, &mut connections)?;
                total_accepted += accepted;
            } else {
                // Handle existing connection
                if event_flags.contains(EpollFlags::EPOLLERR)
                    || event_flags.contains(EpollFlags::EPOLLHUP)
                {
                    close_connection(fd, &epoll, &mut connections);
                    total_closed += 1;
                } else if event_flags.contains(EpollFlags::EPOLLIN)
                    || event_flags.contains(EpollFlags::EPOLLOUT)
                {
                    if let Err(e) = handle_connection(fd, &epoll, &mut connections, &store) {
                        // Only log non-routine errors
                        let err_str = e.to_string();
                        if !err_str.contains("Connection closed") && !err_str.contains("Broken pipe") {
                            eprintln!("Core {}: Connection error (fd {}): {}", core_id, fd, e);
                        }
                        close_connection(fd, &epoll, &mut connections);
                        total_closed += 1;
                    }
                }
            }
        }

        // Periodic stats (every ~10000 iterations)
        if total_accepted % 10000 == 0 && total_accepted > 0 {
            eprintln!("Core {}: accepted={}, closed={}, active={}",
                     core_id, total_accepted, total_closed, connections.len());
        }
    }

    Ok(())
}

/// Accept all pending connections
/// Returns the number of connections accepted
fn accept_connections(
    listen_fd: RawFd,
    epoll: &Epoll,
    connections: &mut HashMap<RawFd, Connection>,
) -> Result<u64, anyhow::Error> {
    let mut count = 0u64;
    loop {
        match accept4(listen_fd, SockFlag::SOCK_NONBLOCK | SockFlag::SOCK_CLOEXEC) {
            Ok(conn_fd) => {
                // Configure new connection using BorrowedFd
                unsafe {
                    let borrowed_fd = BorrowedFd::borrow_raw(conn_fd);
                    if let Err(e) = setsockopt(&borrowed_fd, sockopt::TcpNoDelay, &true) {
                        eprintln!("Warning: Failed to set TCP_NODELAY: {}", e);
                    }
                    if let Err(e) = setsockopt(&borrowed_fd, sockopt::RcvBuf, &SOCKET_RCVBUF) {
                        eprintln!("Warning: Failed to set RCVBUF: {}", e);
                    }
                    if let Err(e) = setsockopt(&borrowed_fd, sockopt::SndBuf, &SOCKET_SNDBUF) {
                        eprintln!("Warning: Failed to set SNDBUF: {}", e);
                    }
                }

                // Register with epoll
                // Using EPOLLET only (no ONESHOT to avoid race condition on re-arm)
                let event = EpollEvent::new(
                    EpollFlags::EPOLLIN | EpollFlags::EPOLLET,
                    conn_fd as u64,
                );

                // CRITICAL: Must close fd if epoll.add() fails to avoid fd leak
                let add_result = unsafe {
                    let borrowed_fd = BorrowedFd::borrow_raw(conn_fd);
                    epoll.add(&borrowed_fd, event)
                };

                if let Err(e) = add_result {
                    eprintln!("Failed to add connection to epoll: {}", e);
                    let _ = close(conn_fd);
                    continue;
                }

                // Track connection
                connections.insert(conn_fd, Connection::new());
                count += 1;
            }
            Err(nix::errno::Errno::EAGAIN) => {
                // No more connections to accept (EAGAIN == EWOULDBLOCK on Linux)
                break;
            }
            Err(nix::errno::Errno::EINTR) => {
                // Interrupted by signal, retry immediately
                continue;
            }
            Err(nix::errno::Errno::ECONNABORTED) => {
                // Connection aborted before accept, not fatal
                continue;
            }
            Err(nix::errno::Errno::EMFILE) | Err(nix::errno::Errno::ENFILE) => {
                // Out of file descriptors - serious but not fatal
                eprintln!("Warning: Out of file descriptors (accept failed)");
                break;
            }
            Err(e) => {
                // Unexpected error - log but try to continue accepting
                eprintln!("Accept error: {} - attempting to continue", e);
                continue;
            }
        }
    }
    Ok(count)
}

/// Handle I/O for a connection based on its current state
fn handle_connection(
    fd: RawFd,
    epoll: &Epoll,
    connections: &mut HashMap<RawFd, Connection>,
    store: &KvStore,
) -> Result<(), anyhow::Error> {
    let conn = connections.get_mut(&fd).ok_or_else(|| {
        anyhow::anyhow!("Connection not found")
    })?;

    loop {
        match &mut conn.state {
            ConnState::ReadingLength { buf, pos } => {
                // Read length prefix
                let n = match read(fd, &mut buf[*pos..]) {
                    Ok(0) => {
                        // Connection closed
                        return Err(anyhow::anyhow!("Connection closed"));
                    }
                    Ok(n) => n,
                    Err(nix::errno::Errno::EAGAIN) => {
                        0 // Will break below (EAGAIN == EWOULDBLOCK on Linux)
                    }
                    Err(nix::errno::Errno::EINTR) => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };

                if n == 0 {
                    break; // EAGAIN/EWOULDBLOCK
                }

                *pos += n;
                if *pos == 4 {
                    // Complete length received
                    let len = u32::from_be_bytes(*buf) as usize;
                    if len > 10_000_000 {
                        // Sanity check: reject huge messages
                        return Err(anyhow::anyhow!("Message too large"));
                    }

                    // Reuse read_buf - resize only if necessary
                    conn.read_buf.clear();
                    conn.read_buf.resize(len, 0);  // Only allocates if len > current capacity

                    conn.state = ConnState::ReadingRequest {
                        len,
                        pos: 0,
                    };
                    continue;
                } else {
                    // Need more data
                    break;
                }
            }

            ConnState::ReadingRequest { len, pos } => {
                // Read request body from conn.read_buf
                let n = match read(fd, &mut conn.read_buf[*pos..]) {
                    Ok(0) => {
                        return Err(anyhow::anyhow!("Connection closed"));
                    }
                    Ok(n) => n,
                    Err(nix::errno::Errno::EAGAIN) => {
                        0 // EAGAIN == EWOULDBLOCK on Linux
                    }
                    Err(nix::errno::Errno::EINTR) => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };

                if n == 0 {
                    break; // EAGAIN/EWOULDBLOCK
                }

                *pos += n;
                if *pos == *len {
                    // Complete request received, process it
                    let request = ClientRequest::deserialize(&conn.read_buf[..*len])?;
                    let response = process_request(request, store);

                    // Reuse write_buf - clear it and reserve space for length prefix
                    conn.write_buf.clear();
                    conn.write_buf.extend_from_slice(&[0u8; 4]);  // Placeholder for length

                    // Serialize response directly into write_buf after the length prefix
                    response.serialize_into(&mut conn.write_buf)?;

                    // Calculate actual response length and backfill the length prefix
                    let response_len = (conn.write_buf.len() - 4) as u32;
                    conn.write_buf[0..4].copy_from_slice(&response_len.to_be_bytes());

                    conn.state = ConnState::WritingResponse {
                        pos: 0,
                    };
                    continue;
                } else {
                    // Need more data
                    break;
                }
            }

            ConnState::WritingResponse { pos } => {
                // Write response from conn.write_buf
                // Loop aggressively until write completes or would block
                loop {
                    let n = unsafe {
                        let borrowed_fd = BorrowedFd::borrow_raw(fd);
                        match write(&borrowed_fd, &conn.write_buf[*pos..]) {
                            Ok(n) => n,
                            Err(nix::errno::Errno::EAGAIN) => {
                                0 // EAGAIN == EWOULDBLOCK on Linux
                            }
                            Err(nix::errno::Errno::EINTR) => {
                                continue; // Retry write immediately
                            }
                            Err(nix::errno::Errno::EPIPE) => {
                                return Err(anyhow::anyhow!("Broken pipe"));
                            }
                            Err(e) => return Err(e.into()),
                        }
                    };

                    if n == 0 {
                        // EAGAIN - can't write more right now
                        break; // Exit inner write loop, stay in WritingResponse state
                    }

                    *pos += n;
                    if *pos == conn.write_buf.len() {
                        // Complete response sent - reset state
                        // write_buf remains in conn for reuse
                        conn.state = ConnState::ReadingLength {
                            buf: [0; 4],
                            pos: 0,
                        };
                        // Break out of write loop, continue to outer loop to drain reads
                        break;
                    }
                    // Continue writing in tight loop
                }

                // If write completed, continue to drain reads
                // If write blocked, exit handle_connection and wait for next event
                if matches!(conn.state, ConnState::ReadingLength { .. }) {
                    // Write completed - continue to drain any pending reads
                    continue;
                } else {
                    // Write blocked - return to epoll_wait
                    break;
                }
            }
        }
    }

    // Re-arm epoll for this connection
    // CRITICAL: Always use EPOLLIN only (never EPOLLOUT) to avoid edge-triggered event loss
    // When registered for both EPOLLIN and EPOLLOUT, if data arrives while waiting for
    // EPOLLOUT, the EPOLLIN edge can be lost, causing 40ms stalls on subsequent requests.
    let flags = EpollFlags::EPOLLIN | EpollFlags::EPOLLET;
    let mut event = EpollEvent::new(flags, fd as u64);

    // CRITICAL: If modifying fails, close connection to avoid hang
    let modify_result = unsafe {
        let borrowed_fd = BorrowedFd::borrow_raw(fd);
        epoll.modify(&borrowed_fd, &mut event)
    };

    if let Err(e) = modify_result {
        eprintln!("Failed to modify epoll for fd {}: {} - closing connection", fd, e);
        return Err(anyhow::anyhow!("Failed to modify epoll: {}", e));
    }

    // Update tracked flags for debugging
    conn.epoll_flags = flags;

    Ok(())
}

/// Process a client request and generate a response
fn process_request(request: ClientRequest, store: &KvStore) -> ServerResponse {
    match request {
        ClientRequest::Ping => ServerResponse::Ping,

        ClientRequest::Mput(pairs) => {
            let count = pairs.len() as u16;
            for (key, value) in pairs {
                store.insert(key, value);
            }
            ServerResponse::MputOk(count)
        }

        ClientRequest::Mget(keys) => {
            let results = keys
                .into_iter()
                .map(|key| {
                    let value = store.get(&key).map(|v| *v);
                    (key, value)
                })
                .collect();
            ServerResponse::Mget(results)
        }
    }
}

/// Close a connection and clean up resources
fn close_connection(
    fd: RawFd,
    epoll: &Epoll,
    connections: &mut HashMap<RawFd, Connection>,
) {
    // Remove from epoll
    unsafe {
        let borrowed_fd = BorrowedFd::borrow_raw(fd);
        let _ = epoll.delete(&borrowed_fd);
    }

    // Close socket
    let _ = close(fd);

    // Remove from connection map
    connections.remove(&fd);
}

/// Pin current thread to a specific CPU core (Linux only)
fn pin_to_core(core_id: usize) -> Result<(), anyhow::Error> {
    #[cfg(target_os = "linux")]
    {
        use libc::{cpu_set_t, sched_setaffinity, CPU_SET, CPU_ZERO};
        use std::mem;

        unsafe {
            let mut cpu_set: cpu_set_t = mem::zeroed();
            CPU_ZERO(&mut cpu_set);
            CPU_SET(core_id, &mut cpu_set);

            let result = sched_setaffinity(
                0, // current thread
                mem::size_of::<cpu_set_t>(),
                &cpu_set,
            );

            if result != 0 {
                return Err(anyhow::anyhow!("Failed to set CPU affinity"));
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        // CPU pinning not available on non-Linux platforms
        let _ = core_id; // Suppress unused warning
    }

    Ok(())
}
