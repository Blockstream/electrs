use std::cell::OnceCell;
use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::io::{BufRead, BufReader, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use std::{env, fs, io};

use base64::prelude::{Engine, BASE64_STANDARD};
#[cfg(feature = "liquid")]
use bitcoin::hex::FromHex;
use error_chain::ChainedError;
use rayon::iter::{IndexedParallelIterator, IntoParallelIterator, ParallelIterator};
use serde_json::{from_str, from_value, Value};

#[cfg(not(feature = "liquid"))]
use bitcoin::consensus::encode::{deserialize_hex, serialize_hex};
#[cfg(feature = "liquid")]
use elements::encode::{deserialize, serialize_hex};

use electrs_macros::trace;

use crate::chain::{Block, BlockHash, BlockHeader, Network, Transaction, Txid, Wtxid};
use crate::metrics::{CounterVec, Gauge, HistogramOpts, HistogramVec, MetricOpts, Metrics};
use crate::signal::Waiter;
use crate::util::{HeaderList, DEFAULT_BLOCKHASH};

use crate::errors::*;

lazy_static! {
    static ref DAEMON_CONNECTION_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_CONNECTION_TIMEOUT").map_or(10, |s| s.parse().unwrap())
    );
    static ref DAEMON_READ_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_READ_TIMEOUT").map_or(10 * 60, |s| s.parse().unwrap())
    );
    static ref DAEMON_WRITE_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_WRITE_TIMEOUT").map_or(10 * 60, |s| s.parse().unwrap())
    );
    // Past bitcoind's -rpcmaxconnections cap the TCP connect still succeeds and the first
    // request waits out DAEMON_READ_TIMEOUT. See `Connection::handshake`.
    static ref DAEMON_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_HANDSHAKE_TIMEOUT").map_or(10, |s| s.parse().unwrap())
    );
    // Minimum delay between *failed* proactive max-age recycle attempts, so that a sustained
    // inability to open new connections doesn't make every request pay a connect timeout.
    static ref DAEMON_CONN_RECYCLE_COOLDOWN: Duration = Duration::from_secs(
        env::var("DAEMON_CONN_RECYCLE_COOLDOWN").map_or(30, |s| s.parse().unwrap())
    );
    // Maximum number of daemon RPCs made on behalf of API clients (transaction broadcast
    // and package submission) that this process may have in flight at once. Instances
    // sharing one daemon each have their own cap. These endpoints are reachable
    // anonymously, so this is what bounds how many threads a slow or wedged daemon can
    // park. Kept well below bitcoind's own rpcthreads/rpcworkqueue so client traffic
    // cannot starve the indexer of daemon capacity. A call abandoned on timeout keeps its
    // slot until the daemon starts answering, for at most DAEMON_READ_TIMEOUT (see
    // `request_proxied`).
    static ref DAEMON_PROXY_MAX_CONCURRENCY: usize =
        env::var("DAEMON_PROXY_MAX_CONCURRENCY").map_or(8, |s| s.parse().unwrap());
    // Read/write timeout for client-proxied RPCs. Deliberately far shorter than
    // DAEMON_READ_TIMEOUT: an API client must get an answer (or a 504) in bounded time,
    // whereas the indexer can afford to wait out a long-running daemon call.
    static ref DAEMON_PROXY_RPC_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_PROXY_RPC_TIMEOUT").map_or(30, |s| s.parse().unwrap())
    );
    // How long a client-proxied RPC waits for a free slot before giving up with
    // `DaemonBusy`, rather than queueing behind an unbounded backlog.
    static ref DAEMON_PROXY_QUEUE_TIMEOUT: Duration = Duration::from_secs(
        env::var("DAEMON_PROXY_QUEUE_TIMEOUT").map_or(5, |s| s.parse().unwrap())
    );
    // Caps on what a single daemon HTTP response may make us buffer. The RPC channel is
    // plaintext with no server authentication, so the peer is only as trustworthy as the
    // network path to it. Environment variables to match the timeouts above; these could
    // equally be `--daemon-*` CLI flags if operators want them in `--help`.
    //
    // bitcoind's header lines are well under 200 bytes.
    static ref DAEMON_MAX_HEADER_LINE_BYTES: usize =
        env::var("DAEMON_MAX_HEADER_LINE_BYTES").map_or(8 * 1024, |s| s.parse().unwrap());
    // Both a count and a byte cap, so neither many short headers nor a few long ones can
    // grow the map without bound.
    static ref DAEMON_MAX_HEADER_COUNT: usize =
        env::var("DAEMON_MAX_HEADER_COUNT").map_or(100, |s| s.parse().unwrap());
    static ref DAEMON_MAX_HEADER_TOTAL_BYTES: usize =
        env::var("DAEMON_MAX_HEADER_TOTAL_BYTES").map_or(64 * 1024, |s| s.parse().unwrap());
    // The largest legitimate reply is a `getblock` with verbose=false, which is hex and so
    // roughly twice the block size (~8 MB for a maximal block), or a `getrawmempool` listing
    // during heavy congestion (tens of MB). Requests are issued individually rather than
    // JSON-RPC batched, so one response is never N blocks.
    static ref DAEMON_MAX_BODY_BYTES: usize =
        env::var("DAEMON_MAX_BODY_BYTES").map_or(128 * 1024 * 1024, |s| s.parse().unwrap());
}

const MAX_ATTEMPTS: u32 = 5;
const RETRY_WAIT_DURATION: Duration = Duration::from_secs(1);
const RECONNECT_RETRY_WAIT_DURATION: Duration = Duration::from_secs(3);
const BLOCK_TEMPLATE_RPC_TIMEOUT: Duration = Duration::from_secs(30);

// estimatesmartfee accepts options.fee_rate_estimator from 32.1, older versions reject it.
#[cfg(not(feature = "liquid"))]
const FEE_RATE_ESTIMATOR_MIN_VERSION: u64 = 32_01_00;

// uptime takes no locks, so it answers even while cs_main is held.
const HANDSHAKE_REQUEST: &str = r#"{"method":"uptime","params":[],"id":0}"#;

fn retry_reconnect_with_backoff<T, F, W>(mut reconnect: F, mut wait: W) -> Result<T>
where
    F: FnMut() -> Result<T>,
    W: FnMut(Duration) -> Result<()>,
{
    loop {
        match reconnect() {
            Ok(value) => return Ok(value),
            Err(e) => {
                warn!("failed connecting to RPC daemon: {}", e.display_chain());
                wait(RECONNECT_RETRY_WAIT_DURATION)?;
            }
        }
    }
}

#[trace]
fn parse_hash<T>(value: &Value) -> Result<T>
where
    T: FromStr,
    T::Err: 'static + std::error::Error + Send,
{
    Ok(T::from_str(
        value
            .as_str()
            .chain_err(|| format!("non-string value: {}", value))?,
    )
    .chain_err(|| format!("non-hex value: {}", value))?)
}

#[trace]
fn header_from_value(value: Value) -> Result<BlockHeader> {
    let header_hex = value
        .as_str()
        .chain_err(|| format!("non-string header: {}", value))?;
    deserialize_value(header_hex)
}

fn block_from_value(value: Value) -> Result<Block> {
    let block_hex = value.as_str().chain_err(|| "non-string block")?;
    deserialize_value(block_hex)
}

fn tx_from_value(value: Value) -> Result<Transaction> {
    let tx_hex = value.as_str().chain_err(|| "non-string tx")?;
    deserialize_value(tx_hex)
}

#[cfg(not(feature = "liquid"))]
fn deserialize_value<T: bitcoin::consensus::Decodable>(hex: &str) -> Result<T> {
    Ok(deserialize_hex(hex)
        .chain_err(|| format!("failed to deserialize {}", std::any::type_name::<T>()))?)
}

#[cfg(feature = "liquid")]
fn deserialize_value<T: elements::encode::Decodable>(hex: &str) -> Result<T> {
    let bytes = Vec::from_hex(hex).chain_err(|| "invalid hex")?;
    Ok(deserialize(&bytes)
        .chain_err(|| format!("failed to deserialize {}", std::any::type_name::<T>()))?)
}

/// Parse JSONRPC error code, if exists.
fn parse_error_code(err: &Value) -> Option<i64> {
    err.as_object()?.get("code")?.as_i64()
}

fn parse_jsonrpc_reply(mut reply: Value, method: &str, expected_id: u64) -> Result<Value> {
    if let Some(reply_obj) = reply.as_object_mut() {
        if let Some(err) = reply_obj.get_mut("error") {
            if !err.is_null() {
                if let Some(code) = parse_error_code(&err) {
                    let msg = err["message"]
                        .as_str()
                        .map_or_else(|| err.to_string(), |s| s.to_string());
                    bail!(ErrorKind::RpcError(code, msg, method.to_string()))
                }
            }
        }
        let id = reply_obj
            .get("id")
            .chain_err(|| format!("no id in reply: {:?}", reply_obj))?
            .clone();
        if id != expected_id {
            bail!(
                "wrong {} response id {}, expected {}",
                method,
                id,
                expected_id
            );
        }
        if let Some(result) = reply_obj.get_mut("result") {
            return Ok(result.take());
        }
        bail!("no result in reply: {:?}", reply_obj);
    }
    bail!("non-object reply: {:?}", reply);
}

#[derive(Serialize, Deserialize, Debug)]
pub struct BlockchainInfo {
    pub chain: String,
    pub blocks: u32,
    pub headers: u32,
    pub bestblockhash: String,
    pub pruned: bool,
    pub verificationprogress: f32,
    pub initialblockdownload: Option<bool>,
}

#[derive(Serialize, Deserialize, Debug)]
struct NetworkInfo {
    version: u64,
    subversion: String,
    relayfee: f64, // in BTC/kB
}

#[derive(Serialize, Deserialize, Debug)]
struct MempoolFeesSubmitPackage {
    base: f64,
    #[serde(rename = "effective-feerate")]
    effective_feerate: Option<f64>,
    #[serde(rename = "effective-includes")]
    effective_includes: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct SubmitPackageResult {
    package_msg: String,
    #[serde(rename = "tx-results")]
    tx_results: HashMap<String, TxResult>,
    #[serde(rename = "replaced-transactions")]
    replaced_transactions: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct TxResult {
    txid: String,
    #[serde(rename = "other-wtxid")]
    other_wtxid: Option<String>,
    vsize: Option<u32>,
    fees: Option<MempoolFeesSubmitPackage>,
    error: Option<String>,
}

impl SubmitPackageResult {
    /// Txids of the transactions accepted into the daemon's mempool by this package submission
    /// (those without a per-transaction error).
    pub fn accepted_txids(&self) -> Vec<Txid> {
        self.tx_results
            .values()
            .filter(|tx| tx.error.is_none())
            .filter_map(|tx| Txid::from_str(&tx.txid).ok())
            .collect()
    }

    /// (txid, wtxid) of the accepted transactions that are in the daemon's mempool exactly as
    /// submitted. `other-wtxid` results are excluded: a same-txid transaction with a different
    /// witness was already there and the submitted one was ignored.
    pub fn accepted_as_submitted(&self) -> Vec<(Txid, Wtxid)> {
        self.tx_results
            .iter()
            .filter(|(_, tx)| tx.error.is_none() && tx.other_wtxid.is_none())
            .filter_map(|(wtxid, tx)| {
                Some((Txid::from_str(&tx.txid).ok()?, Wtxid::from_str(wtxid).ok()?))
            })
            .collect()
    }

    /// Build the response for the Electrum `blockchain.transaction.broadcast_package` method.
    ///
    /// When `verbose` is true, the full `submitpackage` result is returned. Otherwise a compact
    /// `{ success, errors? }` object is returned, where `success` is whether the package was
    /// accepted and `errors` lists any per-transaction errors.
    ///
    /// Ported from romanz/electrs (https://github.com/romanz/electrs).
    pub fn into_electrum_response(self, verbose: bool) -> Value {
        if verbose {
            return json!(self);
        }
        let success = self.package_msg == "success";
        let errors: Vec<Value> = self
            .tx_results
            .values()
            .filter_map(|tx| {
                tx.error
                    .as_ref()
                    .map(|error| json!({ "error": error, "txid": tx.txid }))
            })
            .collect();
        if errors.is_empty() {
            json!({ "success": success })
        } else {
            json!({ "success": success, "errors": errors })
        }
    }
}

pub trait CookieGetter: Send + Sync {
    fn get(&self) -> Result<Vec<u8>>;
}

#[derive(Clone)]
struct ConnectionConfig {
    addr: SocketAddr,
    fallback: Option<SocketAddr>,
    cookie_getter: Arc<dyn CookieGetter>,
    signal: Waiter,
    max_age: Option<Duration>,
    handshakes: CounterVec,
}

impl ConnectionConfig {
    fn connect(&self) -> Result<Connection> {
        Connection::new(
            self.addr,
            self.fallback,
            Arc::clone(&self.cookie_getter),
            self.signal.clone(),
            self.max_age,
            self.handshakes.clone(),
        )
    }

    fn connect_once(&self, io_timeout: Duration) -> Result<Connection> {
        let mut conn = self.connect_once_unchecked(io_timeout)?;
        conn.handshake()?;
        Ok(conn)
    }

    fn connect_once_unchecked(&self, io_timeout: Duration) -> Result<Connection> {
        let (conn, active_addr) = tcp_connect_once(self.addr, self.fallback)?;
        conn.set_read_timeout(Some(io_timeout))
            .chain_err(|| "failed to configure one-shot daemon read timeout")?;
        conn.set_write_timeout(Some(io_timeout))
            .chain_err(|| "failed to configure one-shot daemon write timeout")?;
        Connection::from_stream(
            conn,
            active_addr,
            self.addr,
            self.fallback,
            Arc::clone(&self.cookie_getter),
            self.signal.clone(),
            None, // a one-shot connection never needs proactive recycling
            self.handshakes.clone(),
        )
    }
}

struct Connection {
    tx: TcpStream,
    rx: BufReader<TcpStream>,
    cookie_getter: Arc<dyn CookieGetter>,
    addr: SocketAddr,
    fallback: Option<SocketAddr>,
    // The address this connection is actually established to: either `addr` (primary)
    // or `fallback`. Used for accurate operational logging.
    active_addr: SocketAddr,
    signal: Waiter,
    // When the TCP connection was (re)established, used together with `max_age` to
    // proactively recycle long-lived connections (see `is_expired`).
    established: Instant,
    // Maximum age of a connection before it is proactively recycled, or None for unlimited.
    max_age: Option<Duration>,
    // When the last *failed* proactive recycle attempt happened, used to rate-limit retries
    // (see `DAEMON_CONN_RECYCLE_COOLDOWN`). None until a recycle attempt fails.
    last_recycle_attempt: Option<Instant>,
    // Wall-clock budget for one whole `recv`, taken from the socket read timeout. That timeout
    // only bounds a single read syscall, so a peer that keeps trickling bytes resets it
    // indefinitely and pins the calling thread.
    recv_budget: Duration,
    awaiting_response: bool,
    read_timed_out: bool,
    handshakes: CounterVec,
    #[cfg(not(feature = "liquid"))]
    fee_rate_estimator_supported: Option<bool>,
}

fn configure_stream(conn: &TcpStream) {
    // can only fail if DAEMON_TIMEOUT is 0
    conn.set_read_timeout(Some(*DAEMON_READ_TIMEOUT)).unwrap();
    conn.set_write_timeout(Some(*DAEMON_WRITE_TIMEOUT)).unwrap();
}

/// Shrink the socket read timeout to whatever is left of `deadline`, returning false once
/// nothing is. Called before every blocking read: the socket timeout bounds one syscall, so
/// checking the deadline only between reads lets a peer that sends a byte just before it
/// expires buy itself another full timeout.
fn arm_read_deadline(reader: &BufReader<TcpStream>, deadline: Instant) -> Result<bool> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Ok(false);
    }
    reader
        .get_ref()
        .set_read_timeout(Some(remaining))
        .chain_err(|| ErrorKind::Connection("failed to arm the daemon read deadline".to_owned()))?;
    Ok(true)
}

/// Read one `\n`-terminated line, refusing to buffer more than `max_len` bytes and giving
/// up at `deadline`. Returns `Ok(None)` at a clean EOF before any bytes arrive.
///
/// The budget is checked before the buffer grows rather than after, so an oversized line is
/// refused without ever being allocated. The trailing `\r\n` or `\n` is stripped.
fn read_line_bounded(
    reader: &mut BufReader<TcpStream>,
    max_len: usize,
    deadline: Instant,
    read_timed_out: &mut bool,
) -> Result<Option<String>> {
    let mut raw: Vec<u8> = Vec::new();
    loop {
        *read_timed_out = false;
        if !arm_read_deadline(reader, deadline)? {
            *read_timed_out = true;
            bail!(ErrorKind::Connection(format!(
                "daemon response deadline exceeded while reading a line bytes_read='{}'",
                raw.len()
            )));
        }
        let (chunk_len, done) = {
            let available = match reader.fill_buf() {
                Ok(buf) => buf,
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                // The armed timeout fired. Re-arm and retry: if that was the deadline the
                // next pass reports it, and if time is left this was a short read.
                Err(ref e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    *read_timed_out = true;
                    continue;
                }
                Err(e) => {
                    return Err(e).chain_err(|| {
                        ErrorKind::Connection("failed to read from daemon".to_owned())
                    })
                }
            };
            if available.is_empty() {
                (0, true) // EOF
            } else {
                let (len, found_newline) = match available.iter().position(|&b| b == b'\n') {
                    Some(i) => (i + 1, true),
                    None => (available.len(), false),
                };
                if raw.len() + len > max_len {
                    bail!(ErrorKind::Connection(format!(
                        "daemon response line exceeds cap bytes='{}' max_bytes='{}'",
                        raw.len() + len,
                        max_len
                    )));
                }
                raw.extend_from_slice(&available[..len]);
                (len, found_newline)
            }
        };
        reader.consume(chunk_len);
        if done {
            if chunk_len == 0 && raw.is_empty() {
                return Ok(None);
            }
            break;
        }
    }

    if raw.last() == Some(&b'\n') {
        raw.pop();
    }
    if raw.last() == Some(&b'\r') {
        raw.pop();
    }
    String::from_utf8(raw)
        .map(Some)
        .chain_err(|| ErrorKind::Connection("daemon sent a non-UTF8 response line".to_owned()))
}

/// Read exactly `len` bytes, giving up at `deadline`. Returns short only on EOF, which the
/// caller reports as a truncated response. `len` is the already-validated `Content-Length`,
/// so the allocation is bounded by the cap rather than by what the peer chooses to send.
fn read_body_bounded(
    reader: &mut BufReader<TcpStream>,
    len: usize,
    deadline: Instant,
    read_timed_out: &mut bool,
) -> Result<Vec<u8>> {
    // Grow into the buffer as bytes arrive rather than reserving `len` up front, so a large
    // declared length that is never delivered costs nothing.
    let mut body: Vec<u8> = Vec::with_capacity(len.min(64 * 1024));
    while body.len() < len {
        *read_timed_out = false;
        if !arm_read_deadline(reader, deadline)? {
            *read_timed_out = true;
            bail!(ErrorKind::Connection(format!(
                "daemon response deadline exceeded while reading the body bytes_read='{}' expected_bytes='{}'",
                body.len(),
                len
            )));
        }
        let chunk_len = {
            let available = match reader.fill_buf() {
                Ok(buf) => buf,
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                // The armed timeout fired. Re-arm and retry: if that was the deadline the
                // next pass reports it, and if time is left this was a short read.
                Err(ref e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    *read_timed_out = true;
                    continue;
                }
                Err(e) => {
                    return Err(e).chain_err(|| {
                        ErrorKind::Connection("failed to read from daemon".to_owned())
                    })
                }
            };
            if available.is_empty() {
                0 // EOF
            } else {
                let take = available.len().min(len - body.len());
                body.extend_from_slice(&available[..take]);
                take
            }
        };
        if chunk_len == 0 {
            break;
        }
        reader.consume(chunk_len);
    }
    Ok(body)
}

/// Attempt a single connection to the primary address, falling back to the fallback
/// address once. Returns an error if neither is reachable. Does not retry or back off,
/// so callers that must stay available (e.g. proactive max-age recycling) can give up
/// and keep using their existing connection.
#[trace]
fn tcp_connect_once(
    primary: SocketAddr,
    fallback: Option<SocketAddr>,
) -> Result<(TcpStream, SocketAddr)> {
    let primary_err = match TcpStream::connect_timeout(&primary, *DAEMON_CONNECTION_TIMEOUT) {
        Ok(conn) => {
            configure_stream(&conn);
            return Ok((conn, primary));
        }
        Err(err) => err,
    };
    // Return a single descriptive error and let the caller decide how to log it, rather than
    // warning per-attempt here (which would double-log on the best-effort recycle path).
    match fallback {
        Some(fallback_addr) => {
            debug!(
                "primary daemon at {} unreachable ({}), trying fallback {}",
                primary, primary_err, fallback_addr
            );
            match TcpStream::connect_timeout(&fallback_addr, *DAEMON_CONNECTION_TIMEOUT) {
                Ok(conn) => {
                    info!("connected to fallback daemon at {}", fallback_addr);
                    configure_stream(&conn);
                    Ok((conn, fallback_addr))
                }
                Err(fallback_err) => bail!(ErrorKind::Connection(format!(
                    "failed to connect to primary daemon at {} ({}) and fallback at {} ({})",
                    primary, primary_err, fallback_addr, fallback_err
                ))),
            }
        }
        None => bail!(ErrorKind::Connection(format!(
            "failed to connect to daemon at {}: {}",
            primary, primary_err
        ))),
    }
}

/// Connect to the daemon, retrying indefinitely (with backoff) until a connection
/// succeeds. Used for startup and for reconnecting after a real send/recv failure,
/// where there is no usable connection to fall back to.
#[trace]
fn tcp_connect(
    primary: SocketAddr,
    fallback: Option<SocketAddr>,
    signal: &Waiter,
) -> Result<(TcpStream, SocketAddr)> {
    loop {
        match tcp_connect_once(primary, fallback) {
            Ok(res) => return Ok(res),
            Err(err) => {
                warn!(
                    "{}; backoff 3 seconds before next attempt",
                    err.display_chain()
                );
                signal.wait(Duration::from_secs(3), false)?;
                continue;
            }
        }
    }
}

/// Decide whether an expired connection is due for a (re)attempt at proactive recycling.
/// Returns false when no max age is configured, when the connection is younger than the max
/// age, or when a previous recycle attempt failed less than `cooldown` ago (to avoid paying a
/// connect timeout on every request during a sustained connect failure). Pure for testability.
fn recycle_due(
    age: Duration,
    max_age: Option<Duration>,
    since_last_attempt: Option<Duration>,
    cooldown: Duration,
) -> bool {
    match max_age {
        None => false,
        Some(max_age) => {
            age >= max_age && since_last_attempt.map_or(true, |since| since >= cooldown)
        }
    }
}

impl Connection {
    #[trace]
    fn new(
        addr: SocketAddr,
        fallback: Option<SocketAddr>,
        cookie_getter: Arc<dyn CookieGetter>,
        signal: Waiter,
        max_age: Option<Duration>,
        handshakes: CounterVec,
    ) -> Result<Connection> {
        loop {
            let (conn, active_addr) = tcp_connect(addr, fallback, &signal)?;
            let mut connection = Connection::from_stream(
                conn,
                active_addr,
                addr,
                fallback,
                Arc::clone(&cookie_getter),
                signal.clone(),
                max_age,
                handshakes.clone(),
            )?;
            match connection.handshake() {
                Ok(()) => return Ok(connection),
                Err(e @ Error(ErrorKind::Connection(_), _)) => {
                    // Close it so it does not hold a place in the accept queue while we back off.
                    drop(connection);
                    warn!(
                        "{}; backoff {:?} before next attempt",
                        e.display_chain(),
                        RECONNECT_RETRY_WAIT_DURATION
                    );
                    signal.wait(RECONNECT_RETRY_WAIT_DURATION, false)?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Build a `Connection` wrapper around an already-established TCP stream.
    #[allow(clippy::too_many_arguments)]
    fn from_stream(
        conn: TcpStream,
        active_addr: SocketAddr,
        addr: SocketAddr,
        fallback: Option<SocketAddr>,
        cookie_getter: Arc<dyn CookieGetter>,
        signal: Waiter,
        max_age: Option<Duration>,
        handshakes: CounterVec,
    ) -> Result<Connection> {
        debug!("connected to bitcoind at {}", active_addr);
        let reader = BufReader::new(
            conn.try_clone()
                .chain_err(|| format!("failed to clone {:?}", conn))?,
        );
        // One-shot connections carry a much shorter timeout than the indexer's, so deriving
        // the budget from the socket keeps each caller's existing latency expectations.
        let recv_budget = conn
            .read_timeout()
            .ok()
            .flatten()
            .unwrap_or(*DAEMON_READ_TIMEOUT);
        Ok(Connection {
            tx: conn,
            rx: reader,
            cookie_getter,
            addr,
            fallback,
            active_addr,
            signal,
            established: Instant::now(),
            max_age,
            last_recycle_attempt: None,
            recv_budget,
            awaiting_response: false,
            read_timed_out: false,
            handshakes,
            #[cfg(not(feature = "liquid"))]
            fee_rate_estimator_supported: None,
        })
    }

    /// Confirm the daemon is serving a newly opened connection. Any complete HTTP response
    /// passes, including warmup and empty 401/403 rejections, so the real request still
    /// reports them.
    fn handshake(&mut self) -> Result<()> {
        let budget = (*DAEMON_HANDSHAKE_TIMEOUT).min(self.recv_budget);
        let deadline = Instant::now() + budget;
        let result = self
            .send(HANDSHAKE_REQUEST)
            .and_then(|()| self.read_response_by(deadline));

        match result {
            Ok(response) if response.is_jsonrpc_reply() => {
                self.handshakes.with_label_values(&["ok"]).inc();
                Ok(())
            }
            // Served but busy (503, e.g. a full -rpcworkqueue). Counted apart from "rejected"
            // so overload is not mistaken for misconfiguration. Only fixed text is logged: the
            // reason phrase and body come from upstream.
            Ok(response) if response.is_service_unavailable() => {
                self.handshakes.with_label_values(&["unavailable"]).inc();
                debug!("daemon handshake got HTTP 503 addr='{}'", self.active_addr);
                Ok(())
            }
            // Served but refused (e.g. 401 bad cookie, 403 -rpcwhitelist). Counted apart
            // from "ok" so a misconfigured daemon or a non-bitcoind listener stands out.
            Ok(response) => {
                self.handshakes.with_label_values(&["rejected"]).inc();
                debug!(
                    "daemon handshake was rejected addr='{}' status='{}'",
                    self.active_addr, response.status
                );
                Ok(())
            }
            Err(e @ Error(ErrorKind::Connection(_), _)) if Instant::now() >= deadline => {
                self.handshakes.with_label_values(&["timeout"]).inc();
                Err(e).chain_err(|| {
                    ErrorKind::Connection(format!(
                        "daemon accepted the connection but did not answer the handshake \
                         addr='{}' timeout='{:?}'; it may be overloaded or at its \
                         -rpcmaxconnections limit",
                        self.active_addr, budget
                    ))
                })
            }
            Err(e @ Error(ErrorKind::Connection(_), _)) => {
                self.handshakes.with_label_values(&["error"]).inc();
                Err(e).chain_err(|| {
                    ErrorKind::Connection(format!(
                        "daemon handshake failed addr='{}'",
                        self.active_addr
                    ))
                })
            }
            // Answered, but not as well-formed HTTP (e.g. no Content-Length).
            Err(e) => {
                self.handshakes.with_label_values(&["rejected"]).inc();
                debug!(
                    "daemon handshake got a malformed response addr='{}' error='{}'",
                    self.active_addr, e
                );
                Ok(())
            }
        }
    }

    /// Open an additional connection to the same daemon. This connection stays open, so
    /// use `replace` to swap out a broken one.
    #[trace]
    fn reconnect(&self) -> Result<Connection> {
        Connection::new(
            self.addr,
            self.fallback,
            self.cookie_getter.clone(),
            self.signal.clone(),
            self.max_age,
            self.handshakes.clone(),
        )
    }

    /// Replace this connection with a new one, retrying until it succeeds. The old socket
    /// is shut down first: at bitcoind's -rpcmaxconnections cap the slot it holds is the
    /// one the new socket needs, so keeping it open would leave the new handshake waiting
    /// on ourselves until bitcoind closes the idle socket (-rpcservertimeout).
    fn replace(&mut self) -> Result<()> {
        let _ = self.tx.shutdown(Shutdown::Both);
        *self = self.reconnect()?;
        Ok(())
    }

    /// Swap in a fresh socket for proactive max-age recycling. Returns `Ok(false)` and keeps
    /// this connection if no fresh socket could be opened, so a transient connect failure
    /// does not block requests on a connection that is still healthy.
    ///
    /// The handshake runs only after the swap: at the -rpcmaxconnections cap the fresh
    /// socket can only be served once the old one closes. If another client takes the
    /// freed slot first, the handshake times out within its short budget instead of the
    /// next request waiting out DAEMON_READ_TIMEOUT, and the caller's retry replaces the
    /// connection.
    fn recycle(&mut self) -> Result<bool> {
        let fresh = match self.try_reconnect_once() {
            Ok(fresh) => fresh,
            Err(e) => {
                // Rate-limit retries so we don't pay a connect timeout on every request.
                self.last_recycle_attempt = Some(Instant::now());
                warn!(
                    "failed recycling expired daemon RPC connection, keeping existing connection: {}",
                    e.display_chain()
                );
                return Ok(false);
            }
        };
        let (old_addr, age) = (self.active_addr, self.established.elapsed());
        *self = fresh;
        self.handshake()?;
        debug!(
            "recycled expired daemon RPC connection addr='{}' age='{:?}'",
            old_addr, age
        );
        Ok(true)
    }

    /// Open a fresh socket with a single bounded attempt (primary then fallback) and no
    /// handshake. Used by `recycle`, which handshakes once this connection is dropped.
    #[trace]
    fn try_reconnect_once(&self) -> Result<Connection> {
        let (conn, active_addr) = tcp_connect_once(self.addr, self.fallback)?;
        Connection::from_stream(
            conn,
            active_addr,
            self.addr,
            self.fallback,
            self.cookie_getter.clone(),
            self.signal.clone(),
            self.max_age,
            self.handshakes.clone(),
        )
    }

    /// Whether this connection is due to be proactively recycled now: it has exceeded its
    /// configured `max_age` and no recent recycle attempt has failed within the cooldown.
    /// Always false when no max age is configured (unlimited).
    fn should_recycle(&self) -> bool {
        recycle_due(
            self.established.elapsed(),
            self.max_age,
            self.last_recycle_attempt.map(|at| at.elapsed()),
            *DAEMON_CONN_RECYCLE_COOLDOWN,
        )
    }

    // Called after any proactive recycling, while the connection is exclusively held.
    // Capabilities belong to this socket: pooled workers and replacement connections
    // may reach different daemon versions during an upgrade or failover.
    fn encode_request(&mut self, method: &str, request: &Value) -> Result<String> {
        #[cfg(not(feature = "liquid"))]
        if method == "estimatesmartfee" {
            let supported = match self.fee_rate_estimator_supported {
                Some(supported) => supported,
                None => {
                    let supported = match self.probe_fee_rate_estimator() {
                        Ok(supported) => supported,
                        // Transport failures, overload and warmup are retried by the caller.
                        Err(e @ Error(ErrorKind::Connection(_), _))
                        | Err(e @ Error(ErrorKind::DaemonOverloaded(_), _))
                        | Err(e @ Error(ErrorKind::RpcError(-28, _, _), _)) => return Err(e),
                        // Fee estimates worked before this probe existed, so a rejected
                        // probe (e.g. getnetworkinfo outside -rpcwhitelist) must not stop them.
                        Err(e) => {
                            warn!(
                                "could not detect estimatesmartfee fee_rate_estimator support, \
                                 sending without it addr='{}' error='{}'",
                                self.active_addr, e
                            );
                            false
                        }
                    };
                    self.fee_rate_estimator_supported = Some(supported);
                    supported
                }
            };
            if supported {
                let mut request = request.clone();
                request["params"] = json!([
                    request["params"][0],
                    request["params"][1],
                    { "fee_rate_estimator": "block_policy" }
                ]);
                return Ok(request.to_string());
            }
        }
        #[cfg(feature = "liquid")]
        let _ = method;
        Ok(request.to_string())
    }

    #[cfg(not(feature = "liquid"))]
    fn probe_fee_rate_estimator(&mut self) -> Result<bool> {
        self.send(&json!({"method": "getnetworkinfo", "params": [], "id": 0}).to_string())?;
        // Read the raw response: through `recv` an empty 403 is a connection error, which
        // would make the fee request reconnect and retry forever.
        let response = self.read_response_by(Instant::now() + self.recv_budget)?;
        // A 503 is overload, not a rejection, even with an empty body: `into_jsonrpc_body`
        // reports it so the caller retries instead of caching "unsupported".
        if response.content_length == 0 && !response.is_service_unavailable() {
            bail!("getnetworkinfo was rejected status='{}'", response.status);
        }
        let reply = from_str(&response.into_jsonrpc_body()?).chain_err(|| "invalid JSON")?;
        let info: NetworkInfo = from_value(parse_jsonrpc_reply(reply, "getnetworkinfo", 0)?)
            .chain_err(|| "invalid network info")?;
        Ok(info.version >= FEE_RATE_ESTIMATOR_MIN_VERSION)
    }

    #[trace]
    fn send(&mut self, request: &str) -> Result<()> {
        let cookie = &self.cookie_getter.get()?;
        let msg = format!(
            "POST / HTTP/1.1\nAuthorization: Basic {}\nContent-Length: {}\n\n{}",
            BASE64_STANDARD.encode(cookie),
            request.len(),
            request,
        );
        self.tx.write_all(msg.as_bytes()).chain_err(|| {
            ErrorKind::Connection("disconnected from daemon while sending".to_owned())
        })?;
        self.awaiting_response = true;
        Ok(())
    }

    #[trace]
    fn recv(&mut self) -> Result<String> {
        self.read_response_by(Instant::now() + self.recv_budget)?
            .into_jsonrpc_body()
    }

    /// Read one complete HTTP response by `deadline`, without interpreting its status.
    fn read_response_by(&mut self, deadline: Instant) -> Result<HttpResponse> {
        // The read helpers shrink the socket timeout as the deadline approaches, so put it
        // back on the way out and leave the socket as `configure_stream` set it.
        let restore = self.rx.get_ref().read_timeout().ok().flatten();
        let result = self.read_response(deadline);
        let _ = self.rx.get_ref().set_read_timeout(restore);
        result
    }

    /// Read the status line, which is the proof that the daemon has handled the request.
    fn read_status_line(&mut self, deadline: Instant) -> Result<String> {
        self.read_timed_out = false;
        let status = read_line_bounded(
            &mut self.rx,
            *DAEMON_MAX_HEADER_LINE_BYTES,
            deadline,
            &mut self.read_timed_out,
        )?
        .chain_err(|| {
            ErrorKind::Connection("disconnected from daemon while receiving".to_owned())
        })?;
        self.awaiting_response = false;
        Ok(status)
    }

    fn read_response(&mut self, deadline: Instant) -> Result<HttpResponse> {
        // TODO: use proper HTTP parser.
        let status = self.read_status_line(deadline)?;

        let mut headers = HashMap::new();
        let mut header_count = 0usize;
        let mut header_bytes = 0usize;
        loop {
            let line = read_line_bounded(
                &mut self.rx,
                *DAEMON_MAX_HEADER_LINE_BYTES,
                deadline,
                &mut self.read_timed_out,
            )?
            .chain_err(|| {
                ErrorKind::Connection("disconnected from daemon while reading headers".to_owned())
            })?;
            if line.is_empty() {
                break; // end of the header section, the body follows
            }
            header_count += 1;
            header_bytes += line.len();
            if header_count > *DAEMON_MAX_HEADER_COUNT {
                bail!(ErrorKind::Connection(format!(
                    "daemon sent too many response headers count='{}' max_count='{}'",
                    header_count, *DAEMON_MAX_HEADER_COUNT
                )));
            }
            if header_bytes > *DAEMON_MAX_HEADER_TOTAL_BYTES {
                bail!(ErrorKind::Connection(format!(
                    "daemon response headers exceed cap bytes='{}' max_bytes='{}'",
                    header_bytes, *DAEMON_MAX_HEADER_TOTAL_BYTES
                )));
            }
            let parts: Vec<&str> = line.splitn(2, ": ").collect();
            if parts.len() == 2 {
                headers.insert(parts[0].to_lowercase(), parts[1].to_owned());
            } else {
                warn!("invalid header: {:?}", line);
            }
        }

        let contents_length: &str = headers
            .get("content-length")
            .chain_err(|| format!("Content-Length is missing: {:?}", headers))?;
        let contents_length: usize = contents_length
            .parse()
            .chain_err(|| format!("invalid Content-Length: {:?}", contents_length))?;

        if contents_length > *DAEMON_MAX_BODY_BYTES {
            bail!(ErrorKind::Connection(format!(
                "daemon response body exceeds cap content_length='{}' max_bytes='{}'",
                contents_length, *DAEMON_MAX_BODY_BYTES
            )));
        }

        let mut body = read_body_bounded(
            &mut self.rx,
            contents_length,
            deadline,
            &mut self.read_timed_out,
        )?;
        if body.len() != contents_length {
            bail!(ErrorKind::Connection(format!(
                "truncated daemon response expected_bytes='{}' got_bytes='{}'",
                contents_length,
                body.len()
            )));
        }
        // Content-Length covers the trailing EOL, which is not part of the JSON payload.
        if body.last() == Some(&b'\n') {
            body.pop();
        }
        if body.last() == Some(&b'\r') {
            body.pop();
        }
        let contents = String::from_utf8(body).chain_err(|| {
            ErrorKind::Connection("daemon sent a non-UTF8 response body".to_owned())
        })?;

        Ok(HttpResponse {
            status,
            headers,
            content_length: contents_length,
            body: contents,
        })
    }
}

/// A complete HTTP response from the daemon, before its status is interpreted.
struct HttpResponse {
    status: String,
    headers: HashMap<String, String>,
    content_length: usize,
    body: String,
}

impl HttpResponse {
    /// Whether this carries a JSON-RPC reply: bitcoind answers 200, or 500 for an RPC error,
    /// with a JSON object that has an `id` and a `result` or `error`.
    fn is_jsonrpc_reply(&self) -> bool {
        matches!(
            self.status.as_str(),
            "HTTP/1.1 200 OK" | "HTTP/1.1 500 Internal Server Error"
        ) && from_str::<Value>(&self.body).is_ok_and(|reply| {
            reply.get("id").is_some()
                && (reply.get("result").is_some() || reply.get("error").is_some())
        })
    }

    fn is_service_unavailable(&self) -> bool {
        let mut parts = self.status.split_ascii_whitespace();
        matches!(parts.next(), Some("HTTP/1.0" | "HTTP/1.1")) && parts.next() == Some("503")
    }

    fn into_jsonrpc_body(self) -> Result<String> {
        // bitcoind returns 503 when its RPC work queue is full. Internal callers back off
        // and retry. Use a fixed message because errors can reach logs and API clients.
        if self.is_service_unavailable() {
            bail!(ErrorKind::DaemonOverloaded(
                "daemon returned HTTP 503 Service Unavailable".to_owned()
            ));
        }
        // A JSON-RPC reply always has a body. bitcoind sends empty ones for 401 (bad cookie)
        // and 403 (-rpcwhitelist), and treating those as connection failures makes the
        // caller reconnect and retry, and the client path report the daemon as unavailable.
        if self.content_length == 0 {
            bail!(ErrorKind::Connection(format!(
                "daemon sent an empty response body status='{}' content_length='0'",
                self.status
            )));
        }
        match self.status.as_str() {
            "HTTP/1.1 200 OK" => Ok(self.body),
            "HTTP/1.1 500 Internal Server Error" => {
                debug!("RPC HTTP 500 error: {}", self.body);
                Ok(self.body) // the body should have a JSONRPC error field
            }
            _ => bail!(
                "request failed {:?}: {:?} = {:?}",
                self.status,
                self.headers,
                self.body
            ),
        }
    }
}

/// A counting semaphore for blocking (non-async) callers, used to cap how many daemon RPCs
/// may be in flight on behalf of API clients at any one time.
///
/// Client-triggered RPCs are anonymous and unmetered, so without a cap a caller can open as
/// many concurrent daemon calls as it can open sockets. Each of those calls occupies a
/// thread for as long as the daemon takes to answer, which is what turns a slow daemon into
/// a full API outage. Bounding them means a slow daemon degrades the endpoints that need it
/// and leaves every other endpoint untouched.
struct BlockingSemaphore {
    /// Number of permits still available.
    available: Mutex<usize>,
    released: Condvar,
    capacity: usize,
}

impl BlockingSemaphore {
    fn new(capacity: usize) -> Self {
        // A zero capacity would deadlock every caller, so treat it as "one at a time".
        let capacity = capacity.max(1);
        BlockingSemaphore {
            available: Mutex::new(capacity),
            released: Condvar::new(),
            capacity,
        }
    }

    /// Take a permit, waiting at most `wait_timeout` for one to be released. Returns `None`
    /// if none became available in time, so the caller can fail fast instead of queueing
    /// behind an unbounded backlog of requests to an unresponsive daemon.
    fn acquire(self: &Arc<Self>, wait_timeout: Duration) -> Option<SemaphorePermit> {
        let deadline = Instant::now() + wait_timeout;
        let mut available = self.available.lock().unwrap();
        loop {
            if *available > 0 {
                *available -= 1;
                return Some(SemaphorePermit {
                    semaphore: Arc::clone(self),
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            available = self.released.wait_timeout(available, remaining).unwrap().0;
        }
    }

    fn capacity(&self) -> usize {
        self.capacity
    }
}

/// Returns its permit to the [`BlockingSemaphore`] on drop. Owned rather than borrowed, so
/// it can outlive the call that took it (see `request_proxied`).
struct SemaphorePermit {
    semaphore: Arc<BlockingSemaphore>,
}

impl Drop for SemaphorePermit {
    fn drop(&mut self) {
        *self.semaphore.available.lock().unwrap() += 1;
        self.semaphore.released.notify_one();
    }
}

struct Counter {
    value: Mutex<u64>,
}

impl Counter {
    fn new() -> Self {
        Counter {
            value: Mutex::new(0),
        }
    }

    fn next(&self) -> u64 {
        let mut value = self.value.lock().unwrap();
        *value += 1;
        *value
    }
}

pub struct Daemon {
    daemon_dir: PathBuf,
    blocks_dir: PathBuf,
    network: Network,
    connection_config: ConnectionConfig,
    conn: Mutex<Connection>,
    message_id: Counter, // for monotonic JSONRPC 'id'
    signal: Waiter,

    rpc_threads: Arc<rayon::ThreadPool>,

    // Caps concurrent RPCs issued on behalf of API clients (see `request_proxied`).
    // Shared across reconnects so the cap stays global to the process.
    proxy_limit: Arc<BlockingSemaphore>,

    // monitoring
    latency: HistogramVec,
    size: HistogramVec,
    conn_recycle: CounterVec,
    proxy_rpc: CounterVec,
    proxy_rpc_abandoned: CounterVec,
    proxy_rpc_abandoned_held: Gauge,
}

impl Daemon {
    pub fn new(
        daemon_dir: &PathBuf,
        blocks_dir: &PathBuf,
        daemon_rpc_addr: SocketAddr,
        daemon_rpc_fallback_addr: Option<SocketAddr>,
        daemon_parallelism: usize,
        cookie_getter: Arc<dyn CookieGetter>,
        network: Network,
        signal: Waiter,
        metrics: &Metrics,
        conn_max_age: Option<Duration>,
    ) -> Result<Daemon> {
        let connection_config = ConnectionConfig {
            addr: daemon_rpc_addr,
            fallback: daemon_rpc_fallback_addr,
            cookie_getter,
            signal: signal.clone(),
            max_age: conn_max_age,
            handshakes: metrics.counter_vec(
                MetricOpts::new(
                    "daemon_rpc_conn_handshake",
                    "Handshake probes on newly opened daemon RPC connections (by result)",
                ),
                &["result"],
            ),
        };
        let conn = connection_config.connect()?;
        let daemon = Daemon {
            daemon_dir: daemon_dir.clone(),
            blocks_dir: blocks_dir.clone(),
            network,
            connection_config,
            conn: Mutex::new(conn),
            message_id: Counter::new(),
            signal: signal.clone(),
            rpc_threads: Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(daemon_parallelism)
                    .thread_name(|i| format!("rpc-requests-{}", i))
                    .build()
                    .unwrap(),
            ),
            proxy_limit: Arc::new(BlockingSemaphore::new(*DAEMON_PROXY_MAX_CONCURRENCY)),
            latency: metrics.histogram_vec(
                HistogramOpts::new("daemon_rpc", "Bitcoind RPC latency (in seconds)"),
                &["method"],
            ),
            size: metrics.histogram_vec(
                HistogramOpts::new("daemon_bytes", "Bitcoind RPC size (in bytes)"),
                &["method", "dir"],
            ),
            proxy_rpc: metrics.counter_vec(
                MetricOpts::new(
                    "daemon_rpc_proxied",
                    "Daemon RPCs made on behalf of API clients (by result)",
                ),
                &["result"],
            ),
            proxy_rpc_abandoned: metrics.counter_vec(
                MetricOpts::new(
                    "daemon_rpc_proxied_abandoned",
                    "Abandoned client daemon RPCs (by result)",
                ),
                &["result"],
            ),
            proxy_rpc_abandoned_held: metrics.gauge(MetricOpts::new(
                "daemon_rpc_proxied_abandoned_held",
                "Client RPC slots currently held by abandoned daemon RPCs",
            )),
            conn_recycle: metrics.counter_vec(
                MetricOpts::new(
                    "daemon_rpc_conn_recycled",
                    "Proactive daemon RPC connection recycle attempts (by result)",
                ),
                &["result"],
            ),
        };
        let network_info = daemon.getnetworkinfo()?;
        info!("{:?}", network_info);
        if network_info.version < 16_00_00 {
            bail!(
                "{} is not supported - please use bitcoind 0.16+",
                network_info.subversion,
            )
        }
        let blockchain_info = daemon.getblockchaininfo()?;
        info!("{:?}", blockchain_info);
        if blockchain_info.pruned {
            bail!("pruned node is not supported (use '-prune=0' bitcoind flag)".to_owned())
        }
        loop {
            let info = daemon.getblockchaininfo()?;

            if !info.initialblockdownload.unwrap_or(false) && info.blocks == info.headers {
                break;
            }

            warn!(
                "waiting for bitcoind sync to finish: {}/{} blocks, verification progress: {:.3}%",
                info.blocks,
                info.headers,
                info.verificationprogress * 100.0
            );
            signal.wait(Duration::from_secs(5), false)?;
        }
        Ok(daemon)
    }

    #[trace]
    pub fn reconnect(&self) -> Result<Daemon> {
        // Not through `self.conn`: connecting retries until a handshake succeeds, and
        // holding that lock meanwhile would block requests on the healthy connection.
        let conn = self.connection_config.connect()?;
        Ok(Daemon {
            daemon_dir: self.daemon_dir.clone(),
            blocks_dir: self.blocks_dir.clone(),
            network: self.network,
            connection_config: self.connection_config.clone(),
            conn: Mutex::new(conn),
            message_id: Counter::new(),
            signal: self.signal.clone(),
            rpc_threads: self.rpc_threads.clone(),
            proxy_limit: Arc::clone(&self.proxy_limit),
            latency: self.latency.clone(),
            size: self.size.clone(),
            conn_recycle: self.conn_recycle.clone(),
            proxy_rpc: self.proxy_rpc.clone(),
            proxy_rpc_abandoned: self.proxy_rpc_abandoned.clone(),
            proxy_rpc_abandoned_held: self.proxy_rpc_abandoned_held.clone(),
        })
    }

    #[trace]
    pub fn list_blk_files(&self) -> Result<Vec<PathBuf>> {
        let path = self.blocks_dir.join("blk*.dat");
        debug!("listing block files at {:?}", path);
        let mut paths: Vec<PathBuf> = glob::glob(path.to_str().unwrap())
            .chain_err(|| "failed to list blk*.dat files")?
            .map(|res| res.unwrap())
            .collect();
        paths.sort();
        Ok(paths)
    }

    /// bitcoind v28.0+ defaults to xor-ing all blk*.dat files with this key,
    /// stored in the blocks dir.
    /// See: <https://github.com/bitcoin/bitcoin/pull/28052>
    pub fn read_blk_file_xor_key(&self) -> Result<Option<[u8; 8]>> {
        // From: <https://github.com/bitcoin/bitcoin/blob/v28.0/src/node/blockstorage.cpp#L1160>
        let path = self.blocks_dir.join("xor.dat");
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err).chain_err(|| "failed to read daemon xor.dat file"),
        };
        let xor_key: [u8; 8] = <[u8; 8]>::try_from(bytes.as_slice()).chain_err(|| {
            format!(
                "xor.dat unexpected length: actual: {}, expected: 8",
                bytes.len()
            )
        })?;
        Ok(Some(xor_key))
    }

    pub fn magic(&self) -> u32 {
        self.network.magic()
    }

    #[trace]
    fn call_jsonrpc_on_connection(
        &self,
        method: &str,
        request: &Value,
        conn: &mut Connection,
    ) -> Result<Value> {
        // Proactively recycle connections older than the configured max age. Re-establishing
        // the TCP connection lets a fronting load balancer (e.g. a Kubernetes ClusterSetIP)
        // re-select a backend, so a long-lived connection does not stay pinned to a stale
        // endpoint after node rotations. No-op when no max age is configured (the default).
        if conn.should_recycle() {
            let recycled = conn.recycle();
            let result = if matches!(recycled, Ok(true)) {
                "ok"
            } else {
                "failed"
            };
            self.conn_recycle.with_label_values(&[result]).inc();
            recycled?;
        }
        let timer = self.latency.with_label_values(&[method]).start_timer();
        let request = conn.encode_request(method, request)?;
        conn.send(&request)?;
        self.size
            .with_label_values(&[method, "send"])
            .observe(request.len() as f64);
        let response = conn.recv()?;
        let result: Value = from_str(&response).chain_err(|| "invalid JSON")?;
        timer.observe_duration();
        self.size
            .with_label_values(&[method, "recv"])
            .observe(response.len() as f64);
        Ok(result)
    }

    #[trace]
    fn call_jsonrpc(&self, method: &str, request: &Value) -> Result<Value> {
        let mut conn = self.conn.lock().unwrap();
        self.call_jsonrpc_on_connection(method, request, &mut conn)
    }

    #[trace(method = %method)]
    fn handle_request(&self, method: &str, params: &Value) -> Result<Value> {
        let id = self.message_id.next();
        let req = json!({"method": method, "params": params, "id": id});
        let reply = self.call_jsonrpc(method, &req)?;
        parse_jsonrpc_reply(reply, method, id)
    }

    /// Retry transport failures, warmup and overload until the request succeeds. With an
    /// `overload_budget`, overload (HTTP 503) is retried only within that budget and then
    /// returned, so a caller serving an API client is not held for the whole overload.
    fn retry_request(
        &self,
        method: &str,
        params: &Value,
        overload_budget: Option<Duration>,
    ) -> Result<Value> {
        let overload_deadline = overload_budget.map(|budget| Instant::now() + budget);
        loop {
            match self.handle_request(method, &params) {
                Err(e @ Error(ErrorKind::DaemonOverloaded(_), _)) => {
                    if overload_deadline
                        .is_some_and(|deadline| Instant::now() + Duration::from_secs(3) >= deadline)
                    {
                        return Err(e);
                    }
                    warn!("bitcoind is overloaded: {}", e.display_chain());
                    self.signal.wait(Duration::from_secs(3), false)?;
                    self.conn.lock().unwrap().replace()?;
                    continue;
                }
                Err(e @ Error(ErrorKind::Connection(_), _)) => {
                    warn!("reconnecting to bitcoind: {}", e.display_chain());
                    self.signal.wait(Duration::from_secs(3), false)?;
                    self.conn.lock().unwrap().replace()?;
                    continue;
                }
                Err(e @ Error(ErrorKind::RpcError(-28, _, _), _)) => {
                    warn!("bitcoind is warming up: {}", e.display_chain());
                    self.signal.wait(Duration::from_secs(3), false)?;
                    self.conn.lock().unwrap().replace()?;
                    continue;
                }
                result => return result,
            }
        }
    }

    #[trace]
    fn request(&self, method: &str, params: Value) -> Result<Value> {
        self.retry_request(method, &params, None)
    }

    /// Like `request`, but for reads made on behalf of an API client (light mode): overload
    /// is retried for at most `DAEMON_PROXY_RPC_TIMEOUT`, then returned as
    /// `DaemonOverloaded` instead of holding the client's thread until it clears.
    #[trace]
    fn request_for_client(&self, method: &str, params: Value) -> Result<Value> {
        self.retry_request(method, &params, Some(*DAEMON_PROXY_RPC_TIMEOUT))
    }

    /// Perform one RPC on a fresh connection isolated from singleton RPC users.
    /// Connection and warmup failures are returned to the caller without retrying.
    #[trace]
    fn request_once(&self, method: &str, params: Value, io_timeout: Duration) -> Result<Value> {
        let id = self.message_id.next();
        let req = json!({"method": method, "params": params, "id": id});
        let mut conn = self.connection_config.connect_once(io_timeout)?;
        let reply = self.call_jsonrpc_on_connection(method, &req, &mut conn)?;
        parse_jsonrpc_reply(reply, method, id)
    }

    /// Perform one RPC on behalf of an API client, bounded in both concurrency and time.
    ///
    /// The REST and Electrum endpoints that reach the daemon are anonymous and unmetered,
    /// so they must not use `request`: that path serializes on the process-wide
    /// `Mutex<Connection>` (letting one slow client request stall the indexer and every
    /// other client) and retries transport failures forever (letting one client request
    /// occupy a thread indefinitely). Instead each call gets its own short-lived
    /// connection with a short I/O timeout, and `proxy_limit` caps how many may be in
    /// flight at once. Failures are reported to the client rather than retried.
    ///
    /// bitcoind does not drop a request when its client disconnects, so a call abandoned
    /// before the daemon started answering keeps its slot: a background thread waits on the
    /// same connection until the reply starts (the request finished on that same node), the
    /// connection closes, or DAEMON_READ_TIMEOUT passes. Without this, every timeout would
    /// free a slot while leaving work behind in the daemon's queue. Past DAEMON_READ_TIMEOUT,
    /// or if a proxy in between drops the idle connection, the slot is freed without that
    /// proof and counted as `expired`/`closed` in `daemon_rpc_proxied_abandoned`.
    ///
    /// This includes a timed out handshake. At -rpcmaxconnections its socket may be accepted
    /// ahead of the indexer's, but there are at most `proxy_limit` of those, whereas freeing
    /// the slot would let every further attempt queue one more `uptime`.
    #[trace(method = %method)]
    fn request_proxied(&self, method: &str, params: Value) -> Result<Value> {
        self.request_proxied_with_timeouts(
            method,
            params,
            *DAEMON_PROXY_QUEUE_TIMEOUT,
            *DAEMON_PROXY_RPC_TIMEOUT,
            *DAEMON_READ_TIMEOUT,
        )
    }

    fn request_proxied_with_timeouts(
        &self,
        method: &str,
        params: Value,
        queue_timeout: Duration,
        rpc_timeout: Duration,
        background_timeout: Duration,
    ) -> Result<Value> {
        let permit = self.proxy_limit.acquire(queue_timeout).ok_or_else(|| {
            self.proxy_rpc.with_label_values(&["busy"]).inc();
            Error::from(ErrorKind::DaemonBusy(format!(
                "all {} client RPC slots are in use, gave up waiting after {:?}",
                self.proxy_limit.capacity(),
                queue_timeout
            )))
        })?;

        let id = self.message_id.next();
        let req = json!({"method": method, "params": params, "id": id});
        let mut conn = None;
        let result = (|| {
            conn = Some(self.connection_config.connect_once_unchecked(rpc_timeout)?);
            let conn = conn.as_mut().unwrap();
            conn.handshake()?;
            let reply = self.call_jsonrpc_on_connection(method, &req, conn)?;
            parse_jsonrpc_reply(reply, method, id)
        })();

        if result.is_err()
            && conn
                .as_ref()
                .is_some_and(|conn| conn.awaiting_response && conn.read_timed_out)
        {
            let mut conn = conn.unwrap();
            let abandoned = self.proxy_rpc_abandoned.clone();
            let held = self.proxy_rpc_abandoned_held.clone();
            held.inc();
            match std::thread::Builder::new()
                .name("daemon-proxy-response".to_owned())
                .spawn(move || {
                    let deadline = Instant::now() + background_timeout;
                    let _ = conn.read_status_line(deadline);
                    if !conn.awaiting_response {
                        abandoned.with_label_values(&["answered"]).inc();
                        debug!("abandoned client daemon RPC started answering");
                    } else if Instant::now() >= deadline {
                        abandoned.with_label_values(&["expired"]).inc();
                        warn!(
                            "abandoned client daemon RPC is still unanswered after {:?}, \
                             freeing its slot",
                            background_timeout
                        );
                    } else {
                        abandoned.with_label_values(&["closed"]).inc();
                        warn!(
                            "abandoned client daemon RPC connection closed or failed \
                             without a response, freeing its slot"
                        );
                    }
                    drop(conn);
                    held.dec();
                    drop(permit);
                }) {
                Ok(_) => self.proxy_rpc_abandoned.with_label_values(&["held"]).inc(),
                Err(err) => {
                    self.proxy_rpc_abandoned_held.dec();
                    self.proxy_rpc_abandoned
                        .with_label_values(&["spawn_failed"])
                        .inc();
                    warn!("failed to spawn daemon RPC response reader: {}", err);
                }
            }
        }

        match result {
            Ok(result) => {
                self.proxy_rpc.with_label_values(&["ok"]).inc();
                Ok(result)
            }
            Err(err) => {
                // Report transport-level failures (which include hitting
                // DAEMON_PROXY_RPC_TIMEOUT) distinctly from daemon-level rejections, so
                // callers can answer "the daemon didn't respond" with a gateway error
                // instead of blaming the client's request.
                let unavailable = match err.kind() {
                    ErrorKind::Connection(msg) => Some(format!("{} failed: {}", method, msg)),
                    _ => None,
                };
                match unavailable {
                    Some(msg) => {
                        // The concise message is what the client sees, so log the full
                        // chain (which carries the underlying io error) before dropping it.
                        warn!("client daemon RPC failed: {}", err.display_chain());
                        self.proxy_rpc.with_label_values(&["unavailable"]).inc();
                        Err(ErrorKind::DaemonUnavailable(msg).into())
                    }
                    None if matches!(err.kind(), ErrorKind::DaemonOverloaded(_)) => {
                        self.proxy_rpc.with_label_values(&["overloaded"]).inc();
                        Err(ErrorKind::DaemonOverloaded(format!("{} failed", method)).into())
                    }
                    None => {
                        self.proxy_rpc.with_label_values(&["error"]).inc();
                        Err(err)
                    }
                }
            }
        }
    }

    #[trace]
    fn retry_reconnect(&self) -> Result<Daemon> {
        retry_reconnect_with_backoff(
            || self.reconnect(),
            |duration| self.signal.wait(duration, false),
        )
    }

    // Send requests in parallel over multiple RPC connections as individual JSON-RPC requests (with no JSON-RPC batching),
    // buffering the replies into a vector. If any of the requests fail, processing is terminated and an Err is returned.
    #[trace]
    fn requests(&self, method: &str, params_list: Vec<Value>) -> Result<Vec<Value>> {
        self.rpc_threads
            .install(|| self.requests_iter(method, params_list).collect())
    }

    // Send requests in parallel over multiple RPC connections, iterating over the results without buffering them.
    // Errors are included in the iterator and do not terminate other pending requests.
    //
    // IMPORTANT: The returned parallel iterator must be collected inside self.rpc_threads.install()
    // to ensure it runs on the daemon's own thread pool, not the global rayon pool. This is necessary
    // because the per-thread DAEMON_INSTANCE thread-locals would otherwise be shared across different
    // daemon instances in the same process (e.g. during parallel tests).
    #[trace]
    fn requests_iter<'a>(
        &'a self,
        method: &'a str,
        params_list: Vec<Value>,
    ) -> impl ParallelIterator<Item = Result<Value>> + IndexedParallelIterator + 'a {
        params_list.into_par_iter().map(move |params| {
            // Store a local per-thread Daemon, each with its own TCP connection. These will
            // get initialized as necessary for the `rpc_threads` pool thread managed by rayon.
            thread_local!(static DAEMON_INSTANCE: OnceCell<Daemon> = OnceCell::new());

            DAEMON_INSTANCE.with(|daemon| -> Result<Value> {
                if daemon.get().is_none() {
                    daemon
                        .set(self.retry_reconnect()?)
                        .unwrap_or_else(|_| unreachable!("thread-local cell was just empty"));
                }
                daemon
                    .get()
                    .expect("just initialized above")
                    .retry_request(&method, &params, None)
            })
        })
    }

    // bitcoind JSONRPC API:

    #[trace]
    pub fn getblockchaininfo(&self) -> Result<BlockchainInfo> {
        let info: Value = self.request("getblockchaininfo", json!([]))?;
        Ok(from_value(info).chain_err(|| "invalid blockchain info")?)
    }

    #[trace]
    fn getnetworkinfo(&self) -> Result<NetworkInfo> {
        let info: Value = self.request("getnetworkinfo", json!([]))?;
        Ok(from_value(info).chain_err(|| "invalid network info")?)
    }

    #[trace]
    pub fn getbestblockhash(&self) -> Result<BlockHash> {
        parse_hash(&self.request("getbestblockhash", json!([]))?)
    }

    #[trace]
    pub fn getblockheader(&self, blockhash: &BlockHash) -> Result<BlockHeader> {
        header_from_value(self.request("getblockheader", json!([blockhash, /*verbose=*/ false]))?)
    }

    #[trace]
    pub(crate) fn getblockheight(&self, blockhash: &BlockHash) -> Result<usize> {
        let info = self.request("getblockheader", json!([blockhash, /*verbose=*/ true]))?;
        let height = info.get("height").and_then(|v| v.as_u64()).chain_err(|| {
            format!(
                "bitcoind returned malformed getblockheader info='{:?}'",
                info
            )
        })?;
        usize::try_from(height)
            .chain_err(|| format!("bitcoind returned out-of-range height='{}'", height))
    }

    #[trace]
    pub fn getblockheaders(&self, heights: &[usize]) -> Result<Vec<BlockHeader>> {
        let heights: Vec<Value> = heights.iter().map(|height| json!([height])).collect();
        let params_list: Vec<Value> = self
            .requests("getblockhash", heights)?
            .into_iter()
            .map(|hash| json!([hash, /*verbose=*/ false]))
            .collect();
        let mut result = vec![];
        for h in self.requests("getblockheader", params_list)? {
            result.push(header_from_value(h)?);
        }
        Ok(result)
    }

    #[trace]
    pub fn getblock(&self, blockhash: &BlockHash) -> Result<Block> {
        let block =
            block_from_value(self.request("getblock", json!([blockhash, /*verbose=*/ false]))?)?;
        let returned = block.block_hash();
        if returned != *blockhash {
            bail!(
                "bitcoind returned wrong block for getblock requested_hash='{}' returned_hash='{}'",
                blockhash,
                returned
            );
        }
        Ok(block)
    }

    #[trace]
    pub fn getblock_raw(&self, blockhash: &BlockHash, verbose: u32) -> Result<Value> {
        self.request("getblock", json!([blockhash, verbose]))
    }

    /// `getblock_raw` for a light-mode read made on behalf of an API client: overload is
    /// returned as `DaemonOverloaded` after a bounded retry instead of retried until it clears.
    #[trace]
    pub fn getblock_raw_for_client(&self, blockhash: &BlockHash, verbose: u32) -> Result<Value> {
        self.request_for_client("getblock", json!([blockhash, verbose]))
    }

    #[trace]
    pub fn getblocks(&self, blockhashes: &[BlockHash]) -> Result<Vec<Block>> {
        let params_list: Vec<Value> = blockhashes
            .iter()
            .map(|hash| json!([hash, /*verbose=*/ false]))
            .collect();

        let mut attempts = MAX_ATTEMPTS;
        let values = loop {
            attempts -= 1;

            match self.requests("getblock", params_list.clone()) {
                Ok(blocks) => break blocks,
                Err(e) => {
                    let err_msg = format!("{e:?}");
                    if err_msg.contains("Block not found on disk")
                        || err_msg.contains("Block not available")
                    {
                        // There is a small chance the node returns the header but didn't finish to index the block
                        if attempts == 0 {
                            bail!(
                                "failed to get blocks from bitcoind attempts='0' err='{}'",
                                err_msg
                            );
                        }
                        log::warn!(
                            "getblocks failed, retrying err='{}' attempts_left='{}'",
                            err_msg,
                            attempts
                        );
                    } else {
                        bail!("failed to get blocks from bitcoind err='{}'", err_msg);
                    }
                }
            }
            std::thread::sleep(RETRY_WAIT_DURATION);
        };
        if values.len() != blockhashes.len() {
            bail!(
                "bitcoind returned wrong number of blocks requested='{}' returned='{}'",
                blockhashes.len(),
                values.len()
            );
        }
        let mut blocks = Vec::with_capacity(values.len());
        for (value, requested) in values.into_iter().zip(blockhashes.iter()) {
            let block = block_from_value(value)?;
            let returned = block.block_hash();
            if returned != *requested {
                bail!(
                    "bitcoind returned wrong block for getblocks requested_hash='{}' returned_hash='{}'",
                    requested,
                    returned
                );
            }
            blocks.push(block);
        }
        Ok(blocks)
    }

    /// Fetch the given transactions in parallel over multiple threads and RPC connections,
    /// ignoring any missing ones and returning whatever is available.
    #[trace]
    pub fn gettransactions_available(&self, txids: &[&Txid]) -> Result<HashMap<Txid, Transaction>> {
        const RPC_INVALID_ADDRESS_OR_KEY: i64 = -5;

        let params_list: Vec<Value> = txids
            .iter()
            .map(|txhash| json!([txhash, /*verbose=*/ false]))
            .collect();

        self.rpc_threads.install(|| {
            self.requests_iter("getrawtransaction", params_list)
                .zip(txids)
                .filter_map(|(res, txid)| match res {
                    Ok(val) => Some(tx_from_value(val).map(|tx| (**txid, tx))),
                    // Ignore 'tx not found' errors
                    Err(Error(ErrorKind::RpcError(code, _, _), _))
                        if code == RPC_INVALID_ADDRESS_OR_KEY =>
                    {
                        None
                    }
                    // Terminate iteration if any other errors are encountered
                    Err(e) => Some(Err(e)),
                })
                .collect()
        })
    }

    #[trace]
    /// Fetch a confirmed transaction for a light-mode read made on behalf of an API client:
    /// overload is returned as `DaemonOverloaded` after a bounded retry.
    pub fn gettransaction_raw_for_client(
        &self,
        txid: &Txid,
        blockhash: &BlockHash,
        verbose: bool,
    ) -> Result<Value> {
        self.request_for_client("getrawtransaction", json!([txid, verbose, blockhash]))
    }

    /// Fetch a mempool transaction on behalf of an API client broadcast/package path.
    #[trace]
    pub fn getmempooltx(&self, txhash: &Txid) -> Result<Transaction> {
        let value =
            self.request_proxied("getrawtransaction", json!([txhash, /*verbose=*/ false]))?;
        tx_from_value(value)
    }

    #[trace]
    pub fn getmempooltxids(&self) -> Result<HashSet<Txid>> {
        let res = self.request("getrawmempool", json!([/*verbose=*/ false]))?;
        Ok(serde_json::from_value(res).chain_err(|| "invalid getrawmempool reply")?)
    }

    #[cfg(not(feature = "liquid"))]
    #[trace]
    pub fn getblocktemplate(&self, rules: &[&str]) -> Result<Value> {
        self.request_once(
            "getblocktemplate",
            json!([{ "rules": rules }]),
            BLOCK_TEMPLATE_RPC_TIMEOUT,
        )
    }

    #[cfg(feature = "liquid")]
    #[trace]
    pub fn getnewblockhex(&self) -> Result<String> {
        let value = self.request_once("getnewblockhex", json!([]), BLOCK_TEMPLATE_RPC_TIMEOUT)?;
        value
            .as_str()
            .map(str::to_owned)
            .chain_err(|| "non-string getnewblockhex response")
    }

    #[trace]
    pub fn broadcast(&self, tx: &Transaction) -> Result<Txid> {
        self.broadcast_raw(&serialize_hex(tx))
    }

    /// Broadcast a raw transaction on behalf of an API client.
    ///
    /// Uses the bounded client RPC path (`request_proxied`) rather than the shared
    /// singleton connection: this is reachable anonymously over both the REST and Electrum
    /// interfaces, so it must not be able to stall the indexer or other clients.
    #[trace]
    pub fn broadcast_raw(&self, txhex: &str) -> Result<Txid> {
        let txid = self.request_proxied("sendrawtransaction", json!([txhex]))?;
        Ok(
            Txid::from_str(txid.as_str().chain_err(|| "non-string txid")?)
                .chain_err(|| "failed to parse txid")?,
        )
    }

    pub fn submit_package(
        &self,
        txhex: Vec<String>,
        maxfeerate: Option<f64>,
        maxburnamount: Option<f64>,
    ) -> Result<SubmitPackageResult> {
        let params = match (maxfeerate, maxburnamount) {
            (Some(rate), Some(burn)) => {
                json!([txhex, format!("{:.8}", rate), format!("{:.8}", burn)])
            }
            (Some(rate), None) => json!([txhex, format!("{:.8}", rate)]),
            (None, Some(burn)) => json!([txhex, null, format!("{:.8}", burn)]),
            (None, None) => json!([txhex]),
        };
        // Anonymously reachable, so bounded like broadcast_raw() above.
        let result = self.request_proxied("submitpackage", params)?;
        serde_json::from_value::<SubmitPackageResult>(result)
            .chain_err(|| "invalid submitpackage reply")
    }

    // Get estimated feerates for the provided confirmation targets using a batch RPC request
    // Missing estimates are logged but do not cause a failure, whatever is available is returned
    #[allow(clippy::float_cmp)]
    #[trace]
    pub fn estimatesmartfee_batch(&self, conf_targets: &[u16]) -> Result<HashMap<u16, f64>> {
        let params_list: Vec<Value> = conf_targets
            .iter()
            .map(|t| json!([t, "ECONOMICAL"]))
            .collect();

        Ok(self
            .requests("estimatesmartfee", params_list)?
            .iter()
            .zip(conf_targets)
            .filter_map(|(reply, target)| {
                if !reply["errors"].is_null() {
                    warn!(
                        "failed estimating fee for target {}: {:?}",
                        target, reply["errors"]
                    );
                    return None;
                }

                let feerate = reply["feerate"]
                    .as_f64()
                    .unwrap_or_else(|| panic!("invalid estimatesmartfee response: {:?}", reply));

                if feerate == -1f64 {
                    warn!("not enough data to estimate fee for target {}", target);
                    return None;
                }

                // from BTC/kB to sat/b
                Some((*target, feerate * 100_000f64))
            })
            .collect())
    }

    #[trace]
    fn get_all_headers(&self, tip: &BlockHash) -> Result<Vec<BlockHeader>> {
        const CHUNK_SIZE: usize = 100_000;

        let tip_height = self.getblockheight(tip)?;

        // Chunked so the height allocation stays bounded whatever height bitcoind reports.
        let mut result = vec![];
        for start in (0..=tip_height).step_by(CHUNK_SIZE) {
            let end = start.saturating_add(CHUNK_SIZE - 1).min(tip_height);
            let heights: Vec<usize> = (start..=end).collect();
            let headers = self.getblockheaders(&heights)?;
            if headers.len() != heights.len() {
                bail!(
                    "bitcoind returned wrong number of headers requested='{}' returned='{}'",
                    heights.len(),
                    headers.len()
                );
            }
            result.extend(headers);

            debug!(
                "downloaded {}/{} block headers ({:.0}%)",
                result.len(),
                tip_height + 1,
                result.len() as f32 / (tip_height + 1) as f32 * 100.0
            );
        }

        let mut blockhash = *DEFAULT_BLOCKHASH;
        for header in &result {
            if header.prev_blockhash != blockhash {
                bail!(
                    "bitcoind returned non-contiguous headers expected_prev='{}' got_prev='{}'",
                    blockhash,
                    header.prev_blockhash
                );
            }
            blockhash = header.block_hash();
        }
        if blockhash != *tip {
            bail!(
                "bitcoind headers do not end at requested tip expected_tip='{}' got_tip='{}'",
                tip,
                blockhash
            );
        }
        Ok(result)
    }

    // Returns a list of BlockHeaders in ascending height (i.e. the tip is last).
    #[trace]
    pub fn get_new_headers(
        &self,
        indexed_headers: &HeaderList,
        bestblockhash: &BlockHash,
    ) -> Result<Vec<BlockHeader>> {
        // Iterate back over headers until known blockash is found:
        if indexed_headers.is_empty() {
            info!("downloading all block headers up to {}", bestblockhash);
            return self.get_all_headers(bestblockhash);
        }
        debug!(
            "downloading new block headers ({} already indexed) from {}",
            indexed_headers.len(),
            bestblockhash,
        );
        let mut new_headers = vec![];
        let mut blockhash = *bestblockhash;
        while blockhash != *DEFAULT_BLOCKHASH {
            if indexed_headers.header_by_blockhash(&blockhash).is_some() {
                break;
            }
            let header = self
                .getblockheader(&blockhash)
                .chain_err(|| format!("failed to get {} header", blockhash))?;
            blockhash = header.prev_blockhash;
            new_headers.push(header);
        }
        trace!("downloaded {} block headers", new_headers.len());
        new_headers.reverse(); // so the tip is the last vector entry
        Ok(new_headers)
    }

    #[trace]
    pub fn get_relayfee(&self) -> Result<f64> {
        let relayfee = self.getnetworkinfo()?.relayfee;

        // from BTC/kB to sat/b
        Ok(relayfee * 100_000f64)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        parse_jsonrpc_reply, recycle_due, retry_reconnect_with_backoff, BlockingSemaphore,
        Connection, ConnectionConfig, CookieGetter, Counter, Daemon, DAEMON_MAX_BODY_BYTES,
        DAEMON_MAX_HEADER_LINE_BYTES,
    };
    use crate::chain::Network;
    use crate::errors::{Error, ErrorKind, Result};
    use crate::metrics::{CounterVec, Gauge, HistogramOpts, HistogramVec, MetricOpts};
    use crate::signal::Waiter;
    use error_chain::ChainedError;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    const COOLDOWN: Duration = Duration::from_secs(30);
    const MAX_AGE: Option<Duration> = Some(Duration::from_secs(60));

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn millis(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn accepted_as_submitted_skips_errors_and_other_witnesses() {
        use super::SubmitPackageResult;
        use crate::chain::{Txid, Wtxid};
        use std::str::FromStr;

        let id = |n: u8| format!("{:02x}", n).repeat(32);
        let result: SubmitPackageResult = serde_json::from_value(json!({
            "package_msg": "success",
            "tx-results": {
                id(1): { "txid": id(11), "vsize": 100, "fees": { "base": 0.0001 } },
                id(2): { "txid": id(12), "other-wtxid": id(3) },
                id(4): { "txid": id(14), "error": "bad-txns-inputs-missingorspent" },
            },
        }))
        .unwrap();

        assert_eq!(
            result.accepted_as_submitted(),
            vec![(
                Txid::from_str(&id(11)).unwrap(),
                Wtxid::from_str(&id(1)).unwrap()
            )]
        );
        assert_eq!(result.accepted_txids().len(), 2);
    }

    #[test]
    fn reconnect_failures_are_backed_off_before_retrying() {
        let mut attempts = 0;
        let mut waits = vec![];

        let result = retry_reconnect_with_backoff(
            || {
                attempts += 1;
                if attempts < 3 {
                    bail!("post-connect setup failed");
                }
                Ok(42)
            },
            |duration| {
                waits.push(duration);
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(result, 42);
        assert_eq!(attempts, 3);
        assert_eq!(waits, vec![secs(3), secs(3)]);
    }

    #[test]
    fn reconnect_retry_stops_when_backoff_is_interrupted() {
        let mut attempts = 0;

        let error = retry_reconnect_with_backoff::<(), _, _>(
            || {
                attempts += 1;
                assert_eq!(attempts, 1, "reconnect retried after interrupted backoff");
                bail!("post-connect setup failed")
            },
            |duration| {
                assert_eq!(duration, secs(3));
                bail!("shutdown requested")
            },
        )
        .unwrap_err();

        assert_eq!(attempts, 1);
        assert!(error.to_string().contains("shutdown requested"));
    }

    /// Spawn a fake daemon that runs `respond` against the accepted socket, and hand back a
    /// one-shot `Connection` pointed at it. The connection's I/O timeout doubles as its
    /// whole-request `recv` budget, so `io_timeout` is what the deadline tests turn on.
    fn fake_daemon<F>(io_timeout: Duration, respond: F) -> (Connection, thread::JoinHandle<()>)
    where
        F: FnOnce(TcpStream) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            respond(socket);
        });

        let config = ConnectionConfig {
            addr,
            fallback: None,
            cookie_getter: Arc::new(StaticCookie),
            signal: Waiter::start(crossbeam_channel::never()),
            max_age: None,
            handshakes: test_handshakes(),
        };

        (config.connect_once_unchecked(io_timeout).unwrap(), server)
    }

    /// Go silent until the client hangs up, so the responder thread joins promptly instead
    /// of the test paying for a fixed sleep.
    fn wait_for_close(mut socket: TcpStream) {
        let mut sink = [0u8; 1];
        while matches!(socket.read(&mut sink), Ok(n) if n > 0) {}
    }

    fn connection_error(err: &Error) -> String {
        match err.kind() {
            ErrorKind::Connection(msg) => msg.clone(),
            other => panic!("expected a connection error, got {:?}", other),
        }
    }

    fn test_handshakes() -> CounterVec {
        CounterVec::new(MetricOpts::new("test_handshakes", "test"), &["result"]).unwrap()
    }

    fn handshake_count(config: &ConnectionConfig, result: &str) -> u64 {
        config.handshakes.with_label_values(&[result]).get() as u64
    }

    fn config_for(addr: std::net::SocketAddr) -> ConnectionConfig {
        ConnectionConfig {
            addr,
            fallback: None,
            cookie_getter: Arc::new(StaticCookie),
            signal: Waiter::start(crossbeam_channel::never()),
            max_age: None,
            handshakes: test_handshakes(),
        }
    }

    fn read_request(reader: &mut std::io::BufReader<TcpStream>) -> Option<serde_json::Value> {
        use std::io::BufRead;
        let mut length = 0;
        let mut first = true;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).ok()? == 0 {
                return None;
            }
            if line.trim().is_empty() {
                if first {
                    continue;
                }
                break;
            }
            first = false;
            if let Some(v) = line.strip_prefix("Content-Length: ") {
                length = v.trim().parse().ok()?;
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).ok()?;
        serde_json::from_slice(&body).ok()
    }

    fn serve_jsonrpc(
        socket: TcpStream,
        status: &str,
        reply: impl Fn(&str) -> serde_json::Value,
    ) -> Vec<String> {
        let mut writer = socket.try_clone().unwrap();
        let mut reader = std::io::BufReader::new(socket);
        let mut methods = vec![];
        while let Some(request) = read_request(&mut reader) {
            let method = request["method"].as_str().unwrap_or_default().to_owned();
            let body = reply(&method).to_string();
            let response = format!(
                "HTTP/1.1 {}\r\nContent-Length: {}\r\n\r\n{}\n",
                status,
                body.len() + 1,
                body
            );
            methods.push(method);
            if writer.write_all(response.as_bytes()).is_err() {
                break;
            }
        }
        methods
    }

    #[test]
    fn handshake_times_out_when_the_daemon_never_accepts() {
        // A listener that never accepts behaves like bitcoind past -rpcmaxconnections.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());

        let started = Instant::now();
        let err = match config.connect_once(secs(1)) {
            Ok(_) => panic!("handshake should not pass when the daemon never answers"),
            Err(err) => err,
        };
        let elapsed = started.elapsed();

        let msg = connection_error(&err);
        assert!(
            msg.contains("-rpcmaxconnections"),
            "the error should point at the connection cap, got {:?}",
            msg
        );
        assert!(
            elapsed >= secs(1) && elapsed < secs(3),
            "handshake should give up at its deadline, took {:?}",
            elapsed
        );
        assert_eq!(handshake_count(&config, "timeout"), 1);
        assert_eq!(handshake_count(&config, "ok"), 0);
        drop(listener);
    }

    #[test]
    fn handshake_reports_a_daemon_that_hangs_up() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || drop(listener.accept().unwrap()));

        let err = match config.connect_once(secs(5)) {
            Ok(_) => panic!("handshake should fail when the daemon hangs up"),
            Err(err) => err,
        };
        assert!(matches!(err.kind(), ErrorKind::Connection(_)), "{:?}", err);
        assert_eq!(handshake_count(&config, "error"), 1);
        assert_eq!(handshake_count(&config, "timeout"), 0);
        server.join().unwrap();
    }

    #[test]
    fn handshake_probe_precedes_the_request_on_the_same_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            serve_jsonrpc(
                socket,
                "200 OK",
                |method| json!({"result": method, "error": null, "id": 0}),
            )
        });

        let mut connection = config.connect_once(secs(5)).unwrap();
        connection
            .send(&json!({"method": "getblockcount", "params": [], "id": 1}).to_string())
            .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&connection.recv().unwrap()).unwrap();
        assert_eq!(reply["result"], "getblockcount");
        drop(connection);

        assert_eq!(server.join().unwrap(), vec!["uptime", "getblockcount"]);
        assert_eq!(handshake_count(&config, "ok"), 1);
    }

    #[test]
    #[cfg(not(feature = "liquid"))]
    fn fee_estimator_capability_follows_reconnected_and_recycled_sockets() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for version in [310000, 320100, 310000] {
                let (mut socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(secs(5))).unwrap();
                let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
                // Capability is queried once per socket, even across multiple fee requests.
                for method in [
                    "uptime",
                    "getnetworkinfo",
                    "estimatesmartfee",
                    "estimatesmartfee",
                ] {
                    let request = read_request(&mut reader).unwrap();
                    assert_eq!(request["method"], method);
                    let result = match method {
                        "getnetworkinfo" => json!({
                            "version": version, "subversion": "test", "relayfee": 0.00001
                        }),
                        "estimatesmartfee" => {
                            // The caller's estimate mode is kept either way.
                            let expected = if version >= 320100 {
                                json!([2, "CONSERVATIVE", {"fee_rate_estimator": "block_policy"}])
                            } else {
                                json!([2, "CONSERVATIVE"])
                            };
                            assert_eq!(request["params"], expected);
                            json!({"feerate": 0.00001})
                        }
                        _ => json!(0),
                    };
                    let body =
                        json!({"result": result, "error": null, "id": request["id"]}).to_string();
                    write!(
                        socket,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .unwrap();
                }
            }
        });

        let mut connection = config.connect_once(secs(5)).unwrap();
        for backend in 0..3 {
            if backend == 1 {
                connection = connection.reconnect().unwrap();
            } else if backend == 2 {
                assert!(connection.recycle().unwrap());
            }
            for id in 1..=2 {
                let request =
                    json!({"method": "estimatesmartfee", "params": [2, "CONSERVATIVE"], "id": id});
                let encoded = connection
                    .encode_request("estimatesmartfee", &request)
                    .unwrap();
                connection.send(&encoded).unwrap();
                let reply = serde_json::from_str(&connection.recv().unwrap()).unwrap();
                assert_eq!(
                    parse_jsonrpc_reply(reply, "estimatesmartfee", id).unwrap()["feerate"],
                    0.00001
                );
            }
        }
        server.join().unwrap();
    }

    #[test]
    fn handshake_accepts_empty_forbidden_and_preserves_the_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let mut writer = socket.try_clone().unwrap();
            let mut reader = std::io::BufReader::new(socket);
            assert_eq!(read_request(&mut reader).unwrap()["method"], "uptime");
            writer
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            assert_eq!(
                read_request(&mut reader).unwrap()["method"],
                "getblockcount"
            );
            let body = json!({"result": 123, "error": null, "id": 1}).to_string();
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });

        let mut connection = config.connect_once(secs(5)).unwrap();
        connection
            .send(&json!({"method": "getblockcount", "params": [], "id": 1}).to_string())
            .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&connection.recv().unwrap()).unwrap();
        assert_eq!(reply["result"], 123);
        server.join().unwrap();
        assert_eq!(handshake_count(&config, "rejected"), 1);
        assert_eq!(handshake_count(&config, "ok"), 0);
        assert_eq!(handshake_count(&config, "error"), 0);
    }

    #[test]
    fn recv_reports_a_full_work_queue_as_overloaded() {
        // What bitcoind sends when -rpcworkqueue is full. As DaemonOverloaded, the singleton
        // path waits and retries instead of ending the main loop.
        let (mut connection, server) = fake_daemon(secs(5), |mut socket| {
            let body = "Work queue depth exceeded";
            let _ = socket.write_all(
                format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
                .as_bytes(),
            );
            thread::sleep(millis(200));
        });

        let err = connection.recv().unwrap_err();
        match err.kind() {
            ErrorKind::DaemonOverloaded(msg) => {
                assert_eq!(msg, "daemon returned HTTP 503 Service Unavailable")
            }
            other => panic!("expected DaemonOverloaded, got {:?}", other),
        }
        server.join().unwrap();
    }

    #[test]
    #[cfg(not(feature = "liquid"))]
    fn fee_estimator_probe_does_not_cache_an_empty_503() {
        // An empty 503 is still overload, not a rejected probe: it must reach the caller's
        // retry instead of caching "unsupported" for the connection.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let mut writer = socket.try_clone().unwrap();
            let mut reader = std::io::BufReader::new(socket);
            assert_eq!(read_request(&mut reader).unwrap()["method"], "uptime");
            let body = json!({"result": 0, "error": null, "id": 0}).to_string();
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
            assert_eq!(
                read_request(&mut reader).unwrap()["method"],
                "getnetworkinfo"
            );
            writer
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        });

        let mut connection = config.connect_once(secs(5)).unwrap();
        let request = json!({"method": "estimatesmartfee", "params": [2, "ECONOMICAL"], "id": 1});
        let err = connection
            .encode_request("estimatesmartfee", &request)
            .unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::DaemonOverloaded(_)),
            "{:?}",
            err
        );
        assert_eq!(connection.fee_rate_estimator_supported, None);
        server.join().unwrap();
    }

    #[test]
    fn recv_treats_an_empty_forbidden_as_a_connection_error() {
        // So the singleton path reconnects and retries, and the client path reports the
        // daemon as unavailable instead of blaming the request.
        let (mut connection, server) = fake_daemon(secs(5), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
            thread::sleep(millis(200));
        });

        let err = connection.recv().unwrap_err();
        let msg = connection_error(&err);
        assert!(
            msg.contains("status='HTTP/1.1 401 Unauthorized'"),
            "expected an empty body connection error, got {:?}",
            msg
        );
        server.join().unwrap();
    }

    #[test]
    #[cfg(not(feature = "liquid"))]
    fn fee_estimator_probe_rejection_falls_back_to_plain_estimates() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let mut writer = socket.try_clone().unwrap();
            let mut reader = std::io::BufReader::new(socket);
            assert_eq!(read_request(&mut reader).unwrap()["method"], "uptime");
            let body = json!({"result": 0, "error": null, "id": 0}).to_string();
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
            // getnetworkinfo is outside -rpcwhitelist, and asked about only once.
            assert_eq!(
                read_request(&mut reader).unwrap()["method"],
                "getnetworkinfo"
            );
            writer
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            for id in 1..=2 {
                let request = read_request(&mut reader).unwrap();
                assert_eq!(request["method"], "estimatesmartfee");
                assert_eq!(request["params"], json!([2, "ECONOMICAL"]));
                let body =
                    json!({"result": {"feerate": 0.00001}, "error": null, "id": id}).to_string();
                write!(
                    writer,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });

        let mut connection = config.connect_once(secs(5)).unwrap();
        for id in 1..=2 {
            let request =
                json!({"method": "estimatesmartfee", "params": [2, "ECONOMICAL"], "id": id});
            let encoded = connection
                .encode_request("estimatesmartfee", &request)
                .unwrap();
            connection.send(&encoded).unwrap();
            let reply = serde_json::from_str(&connection.recv().unwrap()).unwrap();
            assert_eq!(
                parse_jsonrpc_reply(reply, "estimatesmartfee", id).unwrap()["feerate"],
                0.00001
            );
        }
        server.join().unwrap();
    }

    #[test]
    fn handshake_accepts_a_warming_up_daemon() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            serve_jsonrpc(
                socket,
                "500 Internal Server Error",
                |_| json!({"result": null, "error": {"code": -28, "message": "Loading"}, "id": 0}),
            )
        });

        let connection = config.connect_once(secs(5)).unwrap();
        drop(connection);
        server.join().unwrap();
        assert_eq!(handshake_count(&config, "ok"), 1);
    }

    /// A daemon with one slot, like bitcoind at -rpcmaxconnections: the next connection is
    /// only served once the current one closes. A socket that stays open is dropped after
    /// `idle`, like -rpcservertimeout, so a regression fails on timing instead of hanging.
    /// Returns the methods each connection sent, in order.
    fn single_slot_daemon(
        listener: TcpListener,
        connections: usize,
        idle: Duration,
    ) -> thread::JoinHandle<Vec<Vec<String>>> {
        thread::spawn(move || {
            (0..connections)
                .map(|_| {
                    let (socket, _) = listener.accept().unwrap();
                    socket.set_read_timeout(Some(idle)).unwrap();
                    serve_jsonrpc(
                        socket,
                        "200 OK",
                        |method| json!({"result": method, "error": null, "id": 0}),
                    )
                })
                .collect()
        })
    }

    fn assert_serves_getblockcount(connection: &mut Connection) {
        connection
            .send(&json!({"method": "getblockcount", "params": [], "id": 1}).to_string())
            .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&connection.recv().unwrap()).unwrap();
        assert_eq!(reply["result"], "getblockcount");
    }

    #[test]
    fn replace_frees_its_own_slot_before_the_new_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = single_slot_daemon(listener, 2, secs(4));

        let mut connection = config.connect().unwrap();
        let started = Instant::now();
        connection.replace().unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < secs(2),
            "the new handshake waited for our own old socket, took {:?}",
            elapsed
        );
        assert_serves_getblockcount(&mut connection);
        drop(connection);

        assert_eq!(
            server.join().unwrap(),
            vec![vec!["uptime"], vec!["uptime", "getblockcount"]]
        );
        assert_eq!(handshake_count(&config, "ok"), 2);
        assert_eq!(handshake_count(&config, "timeout"), 0);
    }

    /// A `Daemon` around a connection to `config`, without the startup RPCs of `Daemon::new`.
    fn daemon_for(config: ConnectionConfig) -> Daemon {
        #[cfg(not(feature = "liquid"))]
        let network = Network::Regtest;
        #[cfg(feature = "liquid")]
        let network = Network::LiquidRegtest;
        let conn = config.connect().unwrap();
        Daemon {
            daemon_dir: PathBuf::new(),
            blocks_dir: PathBuf::new(),
            network,
            signal: config.signal.clone(),
            connection_config: config,
            conn: Mutex::new(conn),
            message_id: Counter::new(),
            rpc_threads: Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .build()
                    .unwrap(),
            ),
            proxy_limit: Arc::new(BlockingSemaphore::new(1)),
            latency: HistogramVec::new(HistogramOpts::new("test_latency", "test"), &["method"])
                .unwrap(),
            size: HistogramVec::new(HistogramOpts::new("test_size", "test"), &["method", "dir"])
                .unwrap(),
            conn_recycle: CounterVec::new(MetricOpts::new("test_recycle", "test"), &["result"])
                .unwrap(),
            proxy_rpc: CounterVec::new(MetricOpts::new("test_proxied", "test"), &["result"])
                .unwrap(),
            proxy_rpc_abandoned: CounterVec::new(
                MetricOpts::new("test_proxied_abandoned", "test"),
                &["result"],
            )
            .unwrap(),
            proxy_rpc_abandoned_held: Gauge::new("test_proxied_abandoned_held", "test").unwrap(),
        }
    }

    #[test]
    fn retry_request_recovers_from_http_503() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = config_for(listener.local_addr().unwrap());
        let (signal_sender, signal_receiver) = crossbeam_channel::bounded(0);
        config.signal = Waiter::start(signal_receiver);
        let server = thread::spawn(move || {
            for exchange in [
                [
                    ("uptime", None),
                    ("getblockcount", Some("HTTP/1.0 503 Busy")),
                ],
                [("uptime", Some("HTTP/1.1 503")), ("getblockcount", None)],
            ] {
                let (mut socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(secs(5))).unwrap();
                let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
                for (method, unavailable_status) in exchange {
                    let request = read_request(&mut reader).unwrap();
                    assert_eq!(request["method"], method);
                    let (status, body) = match unavailable_status {
                        Some(status) => (status, "Work queue depth exceeded".to_owned()),
                        None => (
                            "HTTP/1.1 200 OK",
                            json!({"result": 42, "error": null, "id": request["id"]}).to_string(),
                        ),
                    };
                    write!(
                        socket,
                        "{}\r\nContent-Length: {}\r\n\r\n{}",
                        status,
                        body.len(),
                        body
                    )
                    .unwrap();
                }
            }
            // If a further retry is attempted, stop it instead of leaving the test waiting.
            drop(signal_sender);
        });

        let daemon = daemon_for(config);
        assert_eq!(daemon.request("getblockcount", json!([])).unwrap(), 42);
        server.join().unwrap();
        assert_eq!(handshake_count(&daemon.connection_config, "ok"), 1);
        assert_eq!(handshake_count(&daemon.connection_config, "unavailable"), 1);
        assert_eq!(handshake_count(&daemon.connection_config, "rejected"), 0);
    }

    #[test]
    fn bounded_retry_returns_overload_to_the_client() {
        // With an overload budget (light-mode client reads), a 503 is returned once the
        // budget cannot cover another wait, rather than retried until bitcoind recovers.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let mut writer = socket.try_clone().unwrap();
            let mut reader = std::io::BufReader::new(socket);
            for (method, status, body) in [
                (
                    "uptime",
                    "HTTP/1.1 200 OK",
                    json!({"result": 0, "error": null, "id": 0}).to_string(),
                ),
                (
                    "getblock",
                    "HTTP/1.1 503 Service Unavailable",
                    "Work queue depth exceeded".to_owned(),
                ),
            ] {
                assert_eq!(read_request(&mut reader).unwrap()["method"], method);
                write!(
                    writer,
                    "{}\r\nContent-Length: {}\r\n\r\n{}",
                    status,
                    body.len(),
                    body
                )
                .unwrap();
            }
        });

        let daemon = daemon_for(config);
        let started = Instant::now();
        let err = daemon
            .retry_request("getblock", &json!([]), Some(secs(1)))
            .unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::DaemonOverloaded(_)),
            "{:?}",
            err
        );
        assert!(started.elapsed() < secs(1), "{:?}", started.elapsed());
        server.join().unwrap();
    }

    #[test]
    fn recycling_handshakes_once_the_old_slot_is_free() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = single_slot_daemon(listener, 2, secs(4));

        let mut connection = config.connect().unwrap();
        let started = Instant::now();
        assert!(connection.recycle().unwrap());
        let elapsed = started.elapsed();
        assert!(
            elapsed < secs(2),
            "the handshake waited for our own old socket, took {:?}",
            elapsed
        );
        assert_serves_getblockcount(&mut connection);
        drop(connection);

        assert_eq!(
            server.join().unwrap(),
            vec![vec!["uptime"], vec!["uptime", "getblockcount"]]
        );
        assert_eq!(handshake_count(&config, "ok"), 2);
    }

    #[test]
    fn recycling_fails_fast_when_another_client_takes_the_freed_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = config_for(listener.local_addr().unwrap());
        // Recycle on the first request.
        config.max_age = Some(Duration::ZERO);
        let server = single_slot_daemon(listener, 3, secs(60));

        let daemon = daemon_for(config);
        // Queued ahead of our fresh socket, so it gets the slot our old socket frees.
        let other_client = TcpStream::connect(daemon.connection_config.addr).unwrap();

        let started = Instant::now();
        let request = json!({"method": "getblockcount", "params": [], "id": 1});
        let err = daemon
            .call_jsonrpc("getblockcount", &request)
            .expect_err("the fresh socket should not be served while the slot is taken");
        let elapsed = started.elapsed();

        assert!(
            err.iter()
                .any(|e| e.to_string().contains("-rpcmaxconnections")),
            "the error should point at the connection cap, got {}",
            err.display_chain()
        );
        // The handshake budget, not DAEMON_READ_TIMEOUT.
        assert!(
            elapsed < secs(20),
            "recycling should give up at the handshake deadline, took {:?}",
            elapsed
        );
        assert_eq!(handshake_count(&daemon.connection_config, "timeout"), 1);
        assert_eq!(
            daemon.conn_recycle.with_label_values(&["failed"]).get() as u64,
            1
        );

        drop(other_client);
        drop(daemon);
        let served = server.join().unwrap();
        assert_eq!(served[0], vec!["uptime"]);
        assert!(served[1].is_empty(), "{:?}", served);
    }

    #[test]
    fn daemon_reconnect_does_not_take_the_shared_connection_lock() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for _ in 0..2 {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(secs(5))).unwrap();
                thread::spawn(move || {
                    serve_jsonrpc(
                        socket,
                        "200 OK",
                        |method| json!({"result": method, "error": null, "id": 0}),
                    )
                });
            }
        });

        let daemon = daemon_for(config);
        let (tx, rx) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            // As if a request were in flight on the shared connection.
            let busy = daemon.conn.lock().unwrap();
            scope.spawn(|| tx.send(daemon.reconnect().map(drop)).unwrap());
            let reconnected = rx.recv_timeout(secs(5));
            drop(busy);
            assert!(
                matches!(reconnected, Ok(Ok(()))),
                "reconnect should not wait on the shared connection, got {:?}",
                reconnected.map(|r| r.map_err(|e| e.to_string()))
            );
        });
        server.join().unwrap();
    }

    #[test]
    fn handshake_counts_a_non_jsonrpc_200_as_rejected() {
        // e.g. a proxy or another service answering on the RPC port.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let mut writer = socket.try_clone().unwrap();
            let mut reader = std::io::BufReader::new(socket);
            assert_eq!(read_request(&mut reader).unwrap()["method"], "uptime");
            let body = "<html>hello</html>";
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
            // Wait for the client to hang up.
            let _ = read_request(&mut reader);
        });

        let connection = config.connect_once(secs(5)).unwrap();
        drop(connection);
        server.join().unwrap();
        assert_eq!(handshake_count(&config, "rejected"), 1);
        assert_eq!(handshake_count(&config, "ok"), 0);
    }

    #[test]
    fn handshake_restores_the_socket_read_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            serve_jsonrpc(
                socket,
                "200 OK",
                |_| json!({"result": 0, "error": null, "id": 0}),
            )
        });

        let connection = config.connect_once(secs(5)).unwrap();
        assert_eq!(
            connection.rx.get_ref().read_timeout().unwrap(),
            Some(secs(5))
        );
        drop(connection);
        server.join().unwrap();
    }

    struct StaticCookie;

    impl CookieGetter for StaticCookie {
        fn get(&self) -> Result<Vec<u8>> {
            Ok(b"user:password".to_vec())
        }
    }

    #[test]
    fn one_shot_connection_uses_endpoint_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = ConnectionConfig {
            addr: listener.local_addr().unwrap(),
            fallback: None,
            cookie_getter: Arc::new(StaticCookie),
            signal: Waiter::start(crossbeam_channel::never()),
            max_age: None,
            handshakes: test_handshakes(),
        };

        let connection = config.connect_once_unchecked(secs(2)).unwrap();
        assert_eq!(connection.tx.read_timeout().unwrap(), Some(secs(2)));
        assert_eq!(connection.tx.write_timeout().unwrap(), Some(secs(2)));
    }

    #[test]
    fn no_max_age_never_recycles() {
        // Unlimited (the default): never recycle, regardless of age.
        assert!(!recycle_due(secs(10_000), None, None, COOLDOWN));
    }

    #[test]
    fn younger_than_max_age_does_not_recycle() {
        assert!(!recycle_due(secs(5), MAX_AGE, None, COOLDOWN));
    }

    #[test]
    fn expired_with_no_prior_attempt_recycles() {
        assert!(recycle_due(secs(61), MAX_AGE, None, COOLDOWN));
    }

    #[test]
    fn expired_within_cooldown_waits() {
        // A recent failed attempt should suppress retries until the cooldown elapses,
        // even though the connection is well past its max age.
        assert!(!recycle_due(secs(600), MAX_AGE, Some(secs(5)), COOLDOWN));
    }

    #[test]
    fn expired_after_cooldown_retries() {
        assert!(recycle_due(secs(600), MAX_AGE, Some(secs(31)), COOLDOWN));
    }

    #[test]
    fn one_shot_connection_recv_gives_up_at_the_endpoint_timeout() {
        // A daemon that accepts the connection and then never answers is exactly the
        // failure mode behind XF-05: without a short client-facing timeout the caller
        // blocks for DAEMON_READ_TIMEOUT (10 minutes by default). Hold the accepted socket
        // open for the duration so the read blocks rather than seeing EOF.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let blackhole = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            thread::sleep(secs(5));
            drop(socket);
        });

        let config = ConnectionConfig {
            addr,
            fallback: None,
            cookie_getter: Arc::new(StaticCookie),
            signal: Waiter::start(crossbeam_channel::never()),
            max_age: None,
            handshakes: test_handshakes(),
        };

        let mut connection = config.connect_once_unchecked(secs(1)).unwrap();
        connection
            .send(&json!({"method": "getblockcount"}).to_string())
            .unwrap();

        let started = Instant::now();
        let err = connection.recv().unwrap_err();
        let elapsed = started.elapsed();

        assert!(
            matches!(err.kind(), ErrorKind::Connection(_)),
            "expected a connection error, got {:?}",
            err
        );
        assert!(
            elapsed >= secs(1) && elapsed < secs(4),
            "recv should give up at the endpoint timeout, took {:?}",
            elapsed
        );

        blackhole.join().unwrap();
    }

    #[test]
    fn recv_reads_a_well_formed_response() {
        // Control for the rest of this group. Note the trailing EOL, which Content-Length
        // covers but the JSON payload does not include.
        let body = json!({"result": 42, "error": null, "id": 1}).to_string();
        let payload = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}\n",
            body.len() + 1,
            body
        );

        let (mut connection, server) = fake_daemon(secs(5), move |mut socket| {
            socket.write_all(payload.as_bytes()).unwrap();
            thread::sleep(millis(200));
        });

        assert_eq!(connection.recv().unwrap(), body);
        server.join().unwrap();
    }

    #[test]
    fn recv_rejects_an_endless_header_stream() {
        let (mut connection, server) = fake_daemon(secs(10), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\n");
            while socket
                .write_all(b"X-Filler: aaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n")
                .is_ok()
            {}
        });

        let err = connection.recv().unwrap_err();
        let msg = connection_error(&err);
        assert!(
            msg.contains("too many response headers") || msg.contains("headers exceed cap"),
            "expected a header cap error, got {:?}",
            msg
        );

        drop(connection);
        server.join().unwrap();
    }

    #[test]
    fn recv_rejects_an_oversized_header_line() {
        // The per-line budget is checked before the buffer grows, so one enormous header is
        // refused rather than allocated.
        let oversized = *DAEMON_MAX_HEADER_LINE_BYTES + 1;
        let (mut connection, server) = fake_daemon(secs(10), move |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nX-Filler: ");
            let chunk = vec![b'a'; 1024];
            let mut sent = 0;
            while sent < oversized && socket.write_all(&chunk).is_ok() {
                sent += chunk.len();
            }
        });

        let err = connection.recv().unwrap_err();
        let msg = connection_error(&err);
        assert!(
            msg.contains("line exceeds cap"),
            "expected a line cap error, got {:?}",
            msg
        );

        drop(connection);
        server.join().unwrap();
    }

    #[test]
    fn recv_rejects_a_body_larger_than_the_cap() {
        // The declared length is refused before a single body byte is read.
        let payload = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
            *DAEMON_MAX_BODY_BYTES + 1
        );
        let (mut connection, server) = fake_daemon(secs(5), move |mut socket| {
            let _ = socket.write_all(payload.as_bytes());
            thread::sleep(millis(200));
        });

        let err = connection.recv().unwrap_err();
        let msg = connection_error(&err);
        assert!(
            msg.contains("body exceeds cap"),
            "expected a body cap error, got {:?}",
            msg
        );

        server.join().unwrap();
    }

    #[test]
    fn recv_rejects_a_zero_content_length() {
        // `Content-Length: 0` used to underflow `contents_length - 1`.
        let (mut connection, server) = fake_daemon(secs(5), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
            thread::sleep(millis(200));
        });

        let err = connection.recv().unwrap_err();
        let msg = connection_error(&err);
        assert!(
            msg.contains("content_length='0'"),
            "expected an empty body error, got {:?}",
            msg
        );

        server.join().unwrap();
    }

    #[test]
    fn recv_gives_up_on_a_drip_feeding_daemon() {
        // A peer that sends something before each per-syscall timeout elapses never trips it,
        // so only the whole-request deadline releases the worker.
        let (mut connection, server) = fake_daemon(secs(1), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\n");
            for _ in 0..200 {
                if socket.write_all(b"X").is_err() || socket.flush().is_err() {
                    return;
                }
                thread::sleep(millis(100));
            }
        });

        let started = Instant::now();
        let err = connection.recv().unwrap_err();
        let elapsed = started.elapsed();

        let msg = connection_error(&err);
        assert!(
            msg.contains("deadline exceeded"),
            "expected a deadline error, got {:?}",
            msg
        );
        assert!(
            elapsed >= secs(1) && elapsed < millis(1500),
            "recv should give up at the request deadline, took {:?}",
            elapsed
        );

        drop(connection);
        server.join().unwrap();
    }

    #[test]
    fn recv_deadline_is_not_extended_by_a_write_just_before_it_expires() {
        // A byte arriving at 900ms used to pass the between-reads deadline check and then
        // block for another whole socket timeout, so a 1s budget bought the peer nearly 2s.
        let (mut connection, server) = fake_daemon(secs(1), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\n");
            let _ = socket.flush();
            thread::sleep(millis(900));
            let _ = socket.write_all(b"X");
            let _ = socket.flush();
            wait_for_close(socket);
        });

        let started = Instant::now();
        let err = connection.recv().unwrap_err();
        let elapsed = started.elapsed();

        let msg = connection_error(&err);
        assert!(
            msg.contains("deadline exceeded"),
            "expected a deadline error, got {:?}",
            msg
        );
        assert!(
            elapsed < millis(1500),
            "recv should stop at the 1s budget rather than extend it, took {:?}",
            elapsed
        );

        drop(connection);
        server.join().unwrap();
    }

    #[test]
    fn recv_body_deadline_is_not_extended_by_a_write_just_before_it_expires() {
        // Same as above for the body read, which is the one that handles multi-MB replies.
        let (mut connection, server) = fake_daemon(secs(1), |mut socket| {
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n");
            let _ = socket.flush();
            thread::sleep(millis(900));
            let _ = socket.write_all(b"X");
            let _ = socket.flush();
            wait_for_close(socket);
        });

        let started = Instant::now();
        let err = connection.recv().unwrap_err();
        let elapsed = started.elapsed();

        let msg = connection_error(&err);
        assert!(
            msg.contains("deadline exceeded"),
            "expected a deadline error, got {:?}",
            msg
        );
        assert!(
            elapsed < millis(1500),
            "recv should stop at the 1s budget rather than extend it, took {:?}",
            elapsed
        );

        drop(connection);
        server.join().unwrap();
    }

    #[test]
    fn semaphore_hands_out_capacity_permits() {
        let semaphore = Arc::new(BlockingSemaphore::new(2));
        let first = semaphore.acquire(secs(0));
        let second = semaphore.acquire(secs(0));
        assert!(first.is_some());
        assert!(second.is_some());
        // At capacity: the third caller is refused rather than queued indefinitely.
        assert!(semaphore.acquire(secs(0)).is_none());
    }

    #[test]
    fn semaphore_permit_is_returned_on_drop() {
        let semaphore = Arc::new(BlockingSemaphore::new(1));
        {
            let _permit = semaphore.acquire(secs(0)).unwrap();
            assert!(semaphore.acquire(secs(0)).is_none());
        }
        assert!(semaphore.acquire(secs(0)).is_some());
    }

    #[test]
    fn semaphore_zero_capacity_is_treated_as_one() {
        // A zero cap would wedge every client request, so it is clamped rather than honored.
        let semaphore = Arc::new(BlockingSemaphore::new(0));
        assert_eq!(semaphore.capacity(), 1);
        assert!(semaphore.acquire(secs(0)).is_some());
    }

    #[test]
    fn semaphore_gives_up_after_wait_timeout() {
        let semaphore = Arc::new(BlockingSemaphore::new(1));
        let _permit = semaphore.acquire(secs(0)).unwrap();

        // This is what stops client requests from piling up behind a wedged daemon: the
        // caller waits a bounded time and is then refused.
        let started = Instant::now();
        assert!(semaphore.acquire(Duration::from_millis(150)).is_none());
        assert!(started.elapsed() >= Duration::from_millis(150));
    }

    #[test]
    fn semaphore_wakes_a_waiter_when_a_permit_is_released() {
        let semaphore = Arc::new(BlockingSemaphore::new(1));
        let permit = semaphore.acquire(secs(0)).unwrap();

        let waiter = {
            let semaphore = Arc::clone(&semaphore);
            thread::spawn(move || semaphore.acquire(secs(5)).is_some())
        };

        thread::sleep(Duration::from_millis(50));
        drop(permit);
        assert!(waiter.join().unwrap());
    }

    /// The peer may close with part of our reply unread, which resets the connection.
    fn assert_peer_closed(socket: &mut impl Read) {
        match socket.read(&mut [0; 1]) {
            Ok(0) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("the connection is still open: {:?}", other),
        }
    }

    fn assert_abandoned_counts(
        daemon: &Daemon,
        held: u64,
        answered: u64,
        expired: u64,
        closed: u64,
    ) {
        for (result, expected) in [
            ("held", held),
            ("answered", answered),
            ("expired", expired),
            ("closed", closed),
            ("spawn_failed", 0),
        ] {
            assert_eq!(
                daemon
                    .proxy_rpc_abandoned
                    .with_label_values(&[result])
                    .get(),
                expected,
                "abandoned RPC result: {}",
                result
            );
        }
        assert_eq!(
            daemon.proxy_rpc_abandoned_held.get() as u64,
            held - answered - expired - closed
        );
    }

    fn fake_proxied_daemon(
        respond: impl FnOnce(TcpStream) + Send + 'static,
    ) -> (Daemon, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let indexer = thread::spawn(move || {
                serve_jsonrpc(
                    socket,
                    "200 OK",
                    |_| json!({"result": 42, "error": null, "id": 0}),
                );
            });
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(2))).unwrap();
            socket.set_write_timeout(Some(secs(2))).unwrap();
            let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
            assert_eq!(read_request(&mut reader).unwrap()["method"], "uptime");
            let body = json!({"result": 42, "error": null, "id": 0}).to_string();
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
            assert_eq!(
                read_request(&mut reader).unwrap()["method"],
                "sendrawtransaction"
            );
            drop(reader);
            respond(socket);
            indexer.join().unwrap();
        });
        (daemon_for(config), server)
    }

    #[test]
    fn proxied_immediate_eof_releases_slot_without_background_reader() {
        let (daemon, server) = fake_proxied_daemon(drop);
        let err = daemon
            .request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                secs(0),
                millis(150),
                secs(2),
            )
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
        assert!(daemon.proxy_limit.acquire(secs(0)).is_some());
        assert_abandoned_counts(&daemon, 0, 0, 0, 0);
        drop(daemon);
        server.join().unwrap();
    }

    #[test]
    fn proxied_partial_response_releases_slot_without_background_reader() {
        let (body_tx, body_rx) = std::sync::mpsc::channel();
        let (daemon, server) = fake_proxied_daemon(move |mut socket| {
            let body = json!({"result": 42, "error": null, "id": 1}).to_string();
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .unwrap();
            // The client releases this gate only after its read has timed out.
            body_rx.recv_timeout(secs(5)).unwrap();
            assert_eq!(socket.read(&mut [0; 1]).unwrap(), 0);
        });
        let err = daemon
            .request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                secs(0),
                millis(150),
                secs(2),
            )
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
        assert!(daemon.proxy_limit.acquire(secs(0)).is_some());
        assert_abandoned_counts(&daemon, 0, 0, 0, 0);
        body_tx.send(()).unwrap();
        drop(daemon);
        server.join().unwrap();
    }

    #[test]
    fn proxied_background_stalled_response_releases_slot() {
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        let (daemon, server) = fake_proxied_daemon(move |mut socket| {
            reply_rx.recv_timeout(secs(5)).unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n")
                .unwrap();
            // Never send the body, and keep the socket open until the client closes it.
            assert_peer_closed(&mut socket);
        });
        let err = daemon
            .request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                secs(0),
                millis(150),
                secs(30),
            )
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
        assert_eq!(daemon.proxy_rpc_abandoned_held.get(), 1);
        reply_tx.send(()).unwrap();
        drop(
            daemon
                .proxy_limit
                .acquire(secs(1))
                .expect("a stalled response body kept the slot"),
        );
        assert_abandoned_counts(&daemon, 1, 1, 0, 0);
        drop(daemon);
        server.join().unwrap();
    }

    #[test]
    fn proxied_background_deadline_releases_unanswered_slot() {
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let (daemon, server) = fake_proxied_daemon(move |mut socket| {
            // Keep the connection open without sending a response until the client has
            // observed the background deadline and checked the counters.
            finish_rx.recv_timeout(secs(5)).unwrap();
            assert_eq!(socket.read(&mut [0; 1]).unwrap(), 0);
        });
        let err = daemon
            .request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                secs(0),
                millis(100),
                millis(200),
            )
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
        drop(
            daemon
                .proxy_limit
                .acquire(secs(2))
                .expect("background deadline did not free the slot"),
        );
        assert_abandoned_counts(&daemon, 1, 0, 1, 0);
        finish_tx.send(()).unwrap();
        drop(daemon);
        server.join().unwrap();
    }

    fn check_proxied_timeout(silent_handshake: bool, indexer_reply: bool, eof: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let (closed_tx, closed_rx) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let indexer = thread::spawn(move || {
                serve_jsonrpc(socket, "200 OK", |method| {
                    json!({"result": 42, "error": null,
                        "id": if method == "uptime" { 0 } else { 2 }})
                })
            });

            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            socket.set_write_timeout(Some(secs(5))).unwrap();
            let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
            let mut request = read_request(&mut reader).unwrap();
            assert_eq!(request["method"], "uptime");
            if !silent_handshake {
                let body = json!({"result": 42, "error": null, "id": 0}).to_string();
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
                request = read_request(&mut reader).unwrap();
                assert_eq!(request["method"], "sendrawtransaction");
            }
            finish_rx.recv_timeout(secs(5)).unwrap();
            if !eof {
                let body = json!({"result": 42, "error": null, "id": request["id"]}).to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket.write_all(response.as_bytes()).unwrap();
                // The background reader must close this connection after the reply.
                socket.set_read_timeout(Some(secs(1))).unwrap();
                assert_peer_closed(&mut reader);
                closed_tx.send(()).unwrap();
            }
            drop((reader, socket));

            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            let proxied = serve_jsonrpc(socket, "200 OK", |method| {
                json!({"result": 42, "error": null,
                    "id": if method == "uptime" { 0 } else if indexer_reply { 3 } else { 2 }})
            });
            (indexer.join().unwrap(), proxied)
        });

        let daemon = daemon_for(config);
        let proxy = || {
            daemon.request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                millis(20),
                millis(150),
                secs(5),
            )
        };
        assert!(matches!(
            proxy().unwrap_err().kind(),
            ErrorKind::DaemonUnavailable(_)
        ));
        assert!(matches!(
            proxy().unwrap_err().kind(),
            ErrorKind::DaemonBusy(_)
        ));
        if indexer_reply {
            assert_eq!(daemon.request("getblockcount", json!([])).unwrap(), 42);
            assert!(matches!(
                proxy().unwrap_err().kind(),
                ErrorKind::DaemonBusy(_)
            ));
        }
        finish_tx.send(()).unwrap();
        // Wait for the drain rather than assuming it has run by a particular instant.
        drop(
            daemon
                .proxy_limit
                .acquire(secs(2))
                .expect("background reader kept the slot"),
        );
        if !eof {
            closed_rx.recv_timeout(secs(2)).unwrap();
        }
        assert_abandoned_counts(&daemon, 1, u64::from(!eof), 0, u64::from(eof));
        assert_eq!(proxy().unwrap(), 42);
        assert_eq!(
            daemon.proxy_rpc.with_label_values(&["unavailable"]).get(),
            1
        );
        assert_eq!(
            daemon.proxy_rpc.with_label_values(&["busy"]).get(),
            if indexer_reply { 2 } else { 1 }
        );
        assert_eq!(daemon.proxy_rpc.with_label_values(&["ok"]).get(), 1);
        drop(daemon);
        let (indexer, proxied) = server.join().unwrap();
        assert_eq!(
            indexer,
            if indexer_reply {
                vec!["uptime", "getblockcount"]
            } else {
                vec!["uptime"]
            }
        );
        assert_eq!(proxied, vec!["uptime", "sendrawtransaction"]);
    }

    #[test]
    fn proxied_timeout_holds_slot_until_same_connection_reply() {
        check_proxied_timeout(false, false, false);
    }

    #[test]
    fn proxied_handshake_timeout_holds_slot_until_same_connection_reply() {
        check_proxied_timeout(true, false, false);
    }

    #[test]
    fn held_handshake_does_not_block_a_fresh_indexer_socket_at_the_connection_cap() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = single_slot_daemon(listener, 3, secs(4));
        let daemon = daemon_for(config);

        // The indexer's socket has the only connection slot, so this one is never accepted.
        let err = daemon
            .request_proxied_with_timeouts(
                "sendrawtransaction",
                json!([]),
                secs(0),
                millis(150),
                secs(30),
            )
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
        assert_eq!(daemon.proxy_rpc_abandoned_held.get(), 1);

        // The fresh indexer socket queues behind the held one.
        let started = Instant::now();
        let mut conn = daemon.conn.lock().unwrap();
        conn.replace().unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < secs(2),
            "the held socket kept the connection slot, took {:?}",
            elapsed
        );
        assert_serves_getblockcount(&mut conn);
        drop(conn);
        drop(daemon.proxy_limit.acquire(secs(2)).unwrap());
        assert_abandoned_counts(&daemon, 1, 1, 0, 0);
        drop(daemon);

        assert_eq!(
            server.join().unwrap(),
            vec![
                vec!["uptime"],
                vec!["uptime"],
                vec!["uptime", "getblockcount"]
            ]
        );
    }

    #[test]
    fn proxied_timeout_keeps_slot_after_indexer_reply() {
        check_proxied_timeout(false, true, false);
    }

    #[test]
    fn proxied_timeout_releases_slot_on_eof() {
        check_proxied_timeout(false, false, true);
    }

    #[test]
    fn proxied_complete_error_response_releases_slot_immediately() {
        for status in ["403 Forbidden", "503 Service Unavailable"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let config = config_for(listener.local_addr().unwrap());
            let server = thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(secs(5))).unwrap();
                let indexer = thread::spawn(move || {
                    serve_jsonrpc(
                        socket,
                        "200 OK",
                        |_| json!({"result": 42, "error": null, "id": 0}),
                    )
                });
                for _ in 0..2 {
                    let (mut socket, _) = listener.accept().unwrap();
                    socket.set_read_timeout(Some(secs(5))).unwrap();
                    let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
                    for method in ["uptime", "sendrawtransaction"] {
                        assert_eq!(read_request(&mut reader).unwrap()["method"], method);
                        write!(socket, "HTTP/1.1 {}\r\nContent-Length: 0\r\n\r\n", status).unwrap();
                    }
                    assert_eq!(reader.read(&mut [0; 1]).unwrap(), 0);
                }
                indexer.join().unwrap();
            });
            let daemon = daemon_for(config);
            for _ in 0..2 {
                let err = daemon
                    .request_proxied_with_timeouts(
                        "sendrawtransaction",
                        json!([]),
                        secs(0),
                        millis(150),
                        secs(5),
                    )
                    .unwrap_err();
                if status.starts_with("503") {
                    assert!(matches!(err.kind(), ErrorKind::DaemonOverloaded(_)));
                } else {
                    assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
                }
                assert!(daemon.proxy_limit.acquire(secs(0)).is_some());
            }
            assert_abandoned_counts(&daemon, 0, 0, 0, 0);
            assert_eq!(daemon.proxy_rpc.with_label_values(&["busy"]).get(), 0);
            assert_eq!(
                daemon
                    .proxy_rpc
                    .with_label_values(&[if status.starts_with("503") {
                        "overloaded"
                    } else {
                        "unavailable"
                    }])
                    .get(),
                2
            );
            drop(daemon);
            server.join().unwrap();
        }
    }

    #[test]
    fn proxied_connect_failure_releases_slot_immediately() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config_for(listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(secs(5))).unwrap();
            serve_jsonrpc(
                socket,
                "200 OK",
                |_| json!({"result": 42, "error": null, "id": 0}),
            );
        });
        let mut daemon = daemon_for(config);
        // Keep the port bound without listening, so another test cannot reuse it.
        let closed =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        closed
            .bind(
                &"127.0.0.1:0"
                    .parse::<std::net::SocketAddr>()
                    .unwrap()
                    .into(),
            )
            .unwrap();
        daemon.connection_config.addr = closed.local_addr().unwrap().as_socket().unwrap();
        for _ in 0..2 {
            let err = daemon
                .request_proxied_with_timeouts(
                    "sendrawtransaction",
                    json!([]),
                    secs(0),
                    millis(150),
                    secs(5),
                )
                .unwrap_err();
            assert!(matches!(err.kind(), ErrorKind::DaemonUnavailable(_)));
            assert!(daemon.proxy_limit.acquire(secs(0)).is_some());
        }
        assert_eq!(
            daemon.proxy_rpc.with_label_values(&["unavailable"]).get(),
            2
        );
        assert_abandoned_counts(&daemon, 0, 0, 0, 0);
        assert_eq!(daemon.proxy_rpc.with_label_values(&["busy"]).get(), 0);
        drop(daemon);
        server.join().unwrap();
    }

    #[test]
    fn warmup_error_parses_as_rpc_error() {
        let reply = json!({
            "result": null,
            "error": { "code": -28, "message": "warming up" },
            "id": 1
        });
        match parse_jsonrpc_reply(reply, "getblocktemplate", 1) {
            Err(Error(ErrorKind::RpcError(-28, message, method), _)) => {
                assert_eq!(message, "warming up");
                assert_eq!(method, "getblocktemplate");
            }
            other => panic!("unexpected getblocktemplate warmup result: {:?}", other),
        }
    }
}
