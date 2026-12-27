use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::io::{BufRead, BufReader};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::AsRawFd;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use bitcoin::hashes::{sha256, sha256d::Hash as Sha256dHash, Hash, HashEngine};
use bitcoin::hex::DisplayHex;
use error_chain::ChainedError;
use rand::Rng;
use serde_json::{from_str, Value};

use electrs_macros::trace;

use crate::chain::{BlockHash, Txid};
use crate::config::{Config, RpcLogging};
use crate::electrum::client_io::write_to_client;
use crate::electrum::response::{
    json_rpc_error, warn_limits, JsonRpcV2Error, ResponseBudget, ResponseLimit, ResponseWriter,
};
use crate::electrum::{get_electrum_height, ProtocolVersion};
use crate::errors::*;
use crate::metrics::{
    Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, MetricOpts, Metrics,
};
use crate::new_index::{Query, Utxo};
use crate::util::electrum_merkle::{get_header_merkle_proof, get_id_from_pos, get_tx_merkle_proof};
use crate::util::{
    create_socket, spawn_thread, try_spawn_thread, BlockId, BoolThen, Channel, FullHash,
    HeaderEntry,
};
#[cfg(not(feature = "liquid"))]
use bitcoin::consensus::encode::serialize_hex;
#[cfg(feature = "liquid")]
use elements::encode::serialize_hex;

const ELECTRS_VERSION: &str = env!("CARGO_PKG_VERSION");
const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::new(1, 4);
const PROTOCOL_MIN: ProtocolVersion = ProtocolVersion::new(1, 4);
const MAX_HEADERS: usize = 2016;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);
#[cfg(feature = "electrum-discovery")]
use crate::electrum::DiscoveryManager;
use crate::electrum::ServerFeatures;

fn invalid_params(msg: impl Into<String>) -> Error {
    ErrorKind::InvalidParams(msg.into()).into()
}

// TODO: Sha256dHash should be a generic hash-container (since script hash is single SHA256)
fn hash_from_value(val: Option<&Value>) -> Result<Sha256dHash> {
    let script_hash = val.ok_or_else(|| invalid_params("missing hash"))?;
    let script_hash = script_hash
        .as_str()
        .ok_or_else(|| invalid_params("non-string hash"))?;
    let script_hash = script_hash
        .parse()
        .map_err(|_| invalid_params("non-hex hash"))?;
    Ok(script_hash)
}

fn usize_from_value(val: Option<&Value>, name: &str) -> Result<usize> {
    let val = val.ok_or_else(|| invalid_params(format!("missing {}", name)))?;
    let val = val
        .as_u64()
        .ok_or_else(|| invalid_params(format!("non-integer {}", name)))?;
    Ok(val as usize)
}

fn usize_from_value_or(val: Option<&Value>, name: &str, default: usize) -> Result<usize> {
    if val.is_none() {
        return Ok(default);
    }
    usize_from_value(val, name)
}

fn bool_from_value(val: Option<&Value>, name: &str) -> Result<bool> {
    let val = val.ok_or_else(|| invalid_params(format!("missing {}", name)))?;
    let val = val
        .as_bool()
        .ok_or_else(|| invalid_params(format!("not a bool {}", name)))?;
    Ok(val)
}

fn bool_from_value_or(val: Option<&Value>, name: &str, default: bool) -> Result<bool> {
    if val.is_none() {
        return Ok(default);
    }
    bool_from_value(val, name)
}

// The highest protocol version both sides speak, up to `max` (see server.version in the spec).
fn negotiate_version(client: Option<&Value>, max: ProtocolVersion) -> Result<ProtocolVersion> {
    let parse = |v: &Value| v.as_str()?.parse::<ProtocolVersion>().ok();
    let (client_min, client_max) = match client {
        None | Some(Value::Null) => (Some(PROTOCOL_MIN), Some(PROTOCOL_MIN)),
        Some(Value::Array(range)) if range.len() == 2 => (parse(&range[0]), parse(&range[1])),
        Some(version) => (parse(version), parse(version)),
    };
    match (client_min, client_max.map(|client_max| client_max.min(max))) {
        (Some(client_min), Some(version)) if version >= client_min && version >= PROTOCOL_MIN => {
            Ok(version)
        }
        _ => Err(invalid_params(format!(
            "unsupported protocol version {}",
            json!(client)
        ))),
    }
}

fn jsonrpc_code(e: &Error) -> JsonRpcV2Error {
    match e.kind() {
        ErrorKind::InvalidParams(_) => JsonRpcV2Error::InvalidParams,
        ErrorKind::TooPopular
        | ErrorKind::TooManyUtxos
        | ErrorKind::TooBigHistory
        | ErrorKind::TooManySubscriptions(_) => JsonRpcV2Error::BadRequest,
        // The daemon could not be reached (or we refused to queue for it) for a request
        // made on the client's behalf. This is a downstream failure, not a client error.
        ErrorKind::RpcError(..)
        | ErrorKind::DaemonBusy(_)
        | ErrorKind::DaemonUnavailable(_)
        | ErrorKind::DaemonOverloaded(_) => JsonRpcV2Error::DaemonError,
        ErrorKind::CheckpointProofBusy(_) => JsonRpcV2Error::DaemonError,
        _ => JsonRpcV2Error::InternalError,
    }
}

// TODO: cache status hash computation across connections.
#[trace]
fn get_status_hash(txs: Vec<(Txid, Option<BlockId>)>, query: &Query) -> Option<FullHash> {
    if txs.is_empty() {
        None
    } else {
        let mut engine = sha256::Hash::engine();
        for (txid, blockid) in txs {
            let is_mempool = blockid.is_none();
            let has_unconfirmed_parents = is_mempool
                .and_then(|| Some(query.has_unconfirmed_parents(&txid)))
                .unwrap_or(false);
            let height = get_electrum_height(blockid, has_unconfirmed_parents);
            let part = format!("{}:{}:", txid, height);
            engine.input(part.as_bytes());
        }
        Some(sha256::Hash::from_engine(engine).to_byte_array())
    }
}

fn subscription_allowed<V>(
    status_hashes: &HashMap<Sha256dHash, V>,
    script_hash: &Sha256dHash,
    limit: usize,
) -> bool {
    limit == 0 || status_hashes.len() < limit || status_hashes.contains_key(script_hash)
}

struct Subscription {
    status_hash: Value,
    notifications: u64,
    since: Instant,
}

impl Subscription {
    fn new(status_hash: Value) -> Self {
        Subscription {
            status_hash,
            notifications: 0,
            since: Instant::now(),
        }
    }

    fn observe_end(&self, stats: &Stats) {
        stats
            .subscription_notifications
            .observe(self.notifications as f64);
        stats
            .subscription_lifetime
            .observe(self.since.elapsed().as_secs_f64());
    }
}

enum NotificationKind {
    Header,
    ScriptHash(Sha256dHash),
}

macro_rules! conditionally_log_rpc_event {
    ($self:ident, $event:expr) => {
        if $self.rpc_logging.enabled {
            $self.log_rpc_event($event);
        }
    };
}

#[derive(Clone, Copy)]
struct SubscriptionSnapshot {
    tip: BlockHash,
    history_revision: u64,
    mempool_cursor: u64,
}

struct Connection {
    query: Arc<Query>,
    last_header_entry: Option<HeaderEntry>,
    status_hashes: HashMap<Sha256dHash, Subscription>,
    subscription_snapshot: Option<SubscriptionSnapshot>,
    // Set by server.version, or to PROTOCOL_MIN by any request that comes before it.
    protocol_version: Option<ProtocolVersion>,
    // Shared with the connection reaper (via a Weak), which enforces the
    // maximum connection age by shutting the socket down at the deadline.
    stream: Arc<TcpStream>,
    addr: SocketAddr,
    sender: SyncSender<Message>,
    stats: Arc<Stats>,
    txs_limit: usize,
    subscription_limit: usize,
    max_request_bytes: usize,
    max_response_bytes: usize,
    write_timeout: Option<Duration>,
    response_budget: Arc<ResponseBudget>,
    checkpoint_proof_concurrency_limit: usize,
    server_features: Arc<ServerFeatures>,
    #[cfg(feature = "electrum-discovery")]
    discovery: Option<Arc<DiscoveryManager>>,
    rpc_logging: RpcLogging,
    salt: String,
}

fn hash_ip_with_salt(salt: &str, ip: &str) -> String {
    let mut engine = sha256::Hash::engine();
    engine.input(salt.as_bytes());
    engine.input(ip.as_bytes());
    format!("{:x}", sha256::Hash::from_engine(engine))
}

impl Connection {
    pub fn new(
        query: Arc<Query>,
        stream: Arc<TcpStream>,
        addr: SocketAddr,
        sender: SyncSender<Message>,
        stats: Arc<Stats>,
        txs_limit: usize,
        subscription_limit: usize,
        max_request_bytes: usize,
        max_response_bytes: usize,
        write_timeout: Option<Duration>,
        response_budget: Arc<ResponseBudget>,
        checkpoint_proof_concurrency_limit: usize,
        server_features: Arc<ServerFeatures>,
        #[cfg(feature = "electrum-discovery")] discovery: Option<Arc<DiscoveryManager>>,
        rpc_logging: RpcLogging,
        salt: String,
    ) -> Connection {
        Connection {
            query,
            last_header_entry: None, // disable header subscription for now
            status_hashes: HashMap::new(),
            subscription_snapshot: None,
            protocol_version: None,
            stream,
            addr,
            sender,
            stats,
            txs_limit,
            subscription_limit,
            max_request_bytes,
            max_response_bytes,
            write_timeout,
            response_budget,
            checkpoint_proof_concurrency_limit,
            server_features,
            #[cfg(feature = "electrum-discovery")]
            discovery,
            rpc_logging,
            salt,
        }
    }

    fn blockchain_headers_subscribe(&mut self) -> Result<Value> {
        let entry = self.query.chain().best_header();
        let hex_header = serialize_hex(entry.header());
        let result = json!({"hex": hex_header, "height": entry.height()});
        self.last_header_entry = Some(entry);
        Ok(result)
    }

    fn server_version(&mut self, params: &[Value]) -> Result<Value> {
        let max = self.protocol_version.clone().unwrap_or(PROTOCOL_VERSION);
        let version = negotiate_version(params.get(1), max)?;
        self.protocol_version = Some(version.clone());
        Ok(json!([
            format!("electrs-esplora {}", ELECTRS_VERSION),
            version
        ]))
    }

    fn server_banner(&self) -> Result<Value> {
        Ok(json!(self.query.config().electrum_banner.clone()))
    }

    fn server_features(&self) -> Result<Value> {
        Ok(json!(self.server_features.as_ref()))
    }

    fn server_donation_address(&self) -> Result<Value> {
        Ok(Value::Null)
    }

    fn server_peers_subscribe(&self) -> Result<Value> {
        #[cfg(feature = "electrum-discovery")]
        let servers = self
            .discovery
            .as_ref()
            .map_or_else(|| json!([]), |d| json!(d.get_servers()));

        #[cfg(not(feature = "electrum-discovery"))]
        let servers = json!([]);

        Ok(servers)
    }

    #[cfg(feature = "electrum-discovery")]
    fn server_add_peer(&self, params: &[Value]) -> Result<Value> {
        let discovery = self
            .discovery
            .as_ref()
            .chain_err(|| "discovery is disabled")?;

        let features = params
            .get(0)
            .ok_or_else(|| invalid_params("missing features param"))?
            .clone();
        let features =
            serde_json::from_value(features).map_err(|_| invalid_params("invalid features"))?;

        discovery.add_server_request(self.addr.ip(), features)?;
        Ok(json!(true))
    }

    fn mempool_get_fee_histogram(&self) -> Result<Value> {
        Ok(json!(&self.query.mempool().backlog_stats().fee_histogram))
    }

    fn blockchain_block_header(&self, params: &[Value]) -> Result<Value> {
        let height = usize_from_value(params.get(0), "height")?;
        let cp_height = usize_from_value_or(params.get(1), "cp_height", 0)?;

        if cp_height == 0 {
            let raw_header_hex: String = self
                .query
                .chain()
                .header_by_height(height)
                .map(|entry| serialize_hex(entry.header()))
                .chain_err(|| "missing header")?;
            return Ok(json!(raw_header_hex));
        }
        let (branch, root, proof_cp_hash) = get_header_merkle_proof(
            self.query.chain(),
            height,
            cp_height,
            self.checkpoint_proof_concurrency_limit,
        )?;
        let indexed_headers = self.query.chain().store().headers();
        ensure!(
            indexed_headers
                .header_by_height(cp_height)
                .map(|entry| entry.hash())
                == Some(&proof_cp_hash),
            "chain changed while creating checkpoint merkle proof"
        );
        let raw_header_hex = indexed_headers
            .header_by_height(height)
            .map(|entry| serialize_hex(entry.header()))
            .chain_err(|| "missing header")?;

        Ok(json!({
            "header": raw_header_hex,
            "root": root,
            "branch": branch
        }))
    }

    fn blockchain_block_headers(&self, params: &[Value]) -> Result<Value> {
        let start_height = usize_from_value(params.get(0), "start_height")?;
        let count = MAX_HEADERS.min(usize_from_value(params.get(1), "count")?);
        let cp_height = usize_from_value_or(params.get(2), "cp_height", 0)?;
        let end_height = start_height
            .checked_add(count)
            .chain_err(|| "start_height + count overflows")?;
        if count == 0 || cp_height == 0 {
            let headers: Vec<String> = (start_height..end_height)
                .filter_map(|height| {
                    self.query
                        .chain()
                        .header_by_height(height)
                        .map(|entry| serialize_hex(entry.header()))
                })
                .collect();
            return Ok(json!({
                "count": headers.len(),
                "hex": headers.join(""),
                "max": MAX_HEADERS,
            }));
        }

        let (branch, root, proof_cp_hash) = get_header_merkle_proof(
            self.query.chain(),
            end_height - 1,
            cp_height,
            self.checkpoint_proof_concurrency_limit,
        )?;
        let indexed_headers = self.query.chain().store().headers();
        ensure!(
            indexed_headers
                .header_by_height(cp_height)
                .map(|entry| entry.hash())
                == Some(&proof_cp_hash),
            "chain changed while creating checkpoint merkle proof"
        );
        let headers: Vec<String> = (start_height..end_height)
            .filter_map(|height| {
                indexed_headers
                    .header_by_height(height)
                    .map(|entry| serialize_hex(entry.header()))
            })
            .collect();

        Ok(json!({
            "count": headers.len(),
            "hex": headers.join(""),
            "max": MAX_HEADERS,
            "root": root,
            "branch" : branch,
        }))
    }

    #[trace]
    fn blockchain_estimatefee(&self, params: &[Value]) -> Result<Value> {
        let conf_target = usize_from_value(params.get(0), "blocks_count")?;
        let fee_rate = self
            .query
            .estimate_fee(conf_target as u16)
            .chain_err(|| format!("cannot estimate fee for {} blocks", conf_target))?;
        // convert from sat/b to BTC/kB, as expected by Electrum clients
        Ok(json!(fee_rate / 100_000f64))
    }

    fn blockchain_relayfee(&self) -> Result<Value> {
        let relayfee = self.query.get_relayfee()?;
        // convert from sat/b to BTC/kB, as expected by Electrum clients
        Ok(json!(relayfee / 100_000f64))
    }

    fn blockchain_scripthash_subscribe(&mut self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;

        ensure!(
            subscription_allowed(&self.status_hashes, &script_hash, self.subscription_limit),
            ErrorKind::TooManySubscriptions(self.subscription_limit)
        );

        let history_txids = get_history(&self.query, &script_hash[..], self.txs_limit)?;
        let status_hash = get_status_hash(history_txids, &self.query)
            .map_or(Value::Null, |h| json!(h.to_lower_hex_string()));

        match self.status_hashes.get_mut(&script_hash) {
            Some(subscription) => subscription.status_hash = status_hash.clone(),
            None => {
                self.status_hashes
                    .insert(script_hash, Subscription::new(status_hash.clone()));
                self.stats.subscriptions.inc();
            }
        }
        Ok(status_hash)
    }

    fn blockchain_scripthash_unsubscribe(&mut self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;

        match self.status_hashes.remove(&script_hash) {
            None => Ok(json!(false)),
            Some(subscription) => {
                subscription.observe_end(&self.stats);
                self.stats.subscriptions.dec();
                Ok(json!(true))
            }
        }
    }

    #[cfg(not(feature = "liquid"))]
    fn blockchain_scripthash_get_balance(&self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;
        let (chain_stats, mempool_stats) = self.query.stats(&script_hash[..])?;

        Ok(json!({
            "confirmed": chain_stats.funded_txo_sum.saturating_sub(chain_stats.spent_txo_sum),
            "unconfirmed": mempool_stats.funded_txo_sum as i64 - mempool_stats.spent_txo_sum as i64,
        }))
    }

    fn blockchain_scripthash_get_history(&self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;
        let history_txids = get_history(&self.query, &script_hash[..], self.txs_limit)?;

        Ok(json!(history_txids
            .into_iter()
            .map(|(txid, blockid)| {
                let is_mempool = blockid.is_none();
                let fee = is_mempool.and_then(|| self.query.get_mempool_tx_fee(&txid));
                let has_unconfirmed_parents = is_mempool
                    .and_then(|| Some(self.query.has_unconfirmed_parents(&txid)))
                    .unwrap_or(false);
                let height = get_electrum_height(blockid, has_unconfirmed_parents);
                GetHistoryResult { txid, height, fee }
            })
            .collect::<Vec<_>>()))
    }

    fn blockchain_scripthash_get_mempool(&self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;
        // ask for one extra more than the limit and fail if it exists, to avoid silently truncating
        let mempool_txids = self
            .query
            .mempool()
            .history_txids(&script_hash[..], self.txs_limit + 1);
        ensure!(mempool_txids.len() <= self.txs_limit, ErrorKind::TooPopular);

        Ok(json!(mempool_txids
            .into_iter()
            .map(|txid| {
                let fee = self.query.get_mempool_tx_fee(&txid);
                let has_unconfirmed_parents = self.query.has_unconfirmed_parents(&txid);
                // per the Electrum protocol: 0 if all inputs are confirmed, -1 otherwise
                let height = if has_unconfirmed_parents { -1 } else { 0 };
                GetHistoryResult { txid, height, fee }
            })
            .collect::<Vec<_>>()))
    }

    fn blockchain_scripthash_listunspent(&self, params: &[Value]) -> Result<Value> {
        let script_hash = hash_from_value(params.get(0))?;
        let utxos = self.query.utxo(&script_hash[..])?;

        let to_json = |utxo: Utxo| {
            let json = json!({
                "height": utxo.confirmed.map_or(0, |b| b.height),
                "tx_pos": utxo.vout,
                "tx_hash": utxo.txid,
                "value": utxo.value,
            });

            #[cfg(feature = "liquid")]
            let json = {
                let mut json = json;
                json["asset"] = json!(utxo.asset);
                json["nonce"] = json!(utxo.nonce);
                json
            };

            json
        };

        Ok(json!(Value::Array(
            utxos.into_iter().map(to_json).collect()
        )))
    }

    fn blockchain_transaction_broadcast(&self, params: &[Value]) -> Result<Value> {
        let tx = params.get(0).ok_or_else(|| invalid_params("missing tx"))?;
        let tx = tx
            .as_str()
            .ok_or_else(|| invalid_params("non-string tx"))?
            .to_string();
        let txid = self.query.broadcast_raw(&tx)?;
        if let Err(e) = self.sender.try_send(Message::PeriodicUpdate) {
            warn!("failed to issue PeriodicUpdate after broadcast: {}", e);
        }
        Ok(json!(txid))
    }

    // Ported from romanz/electrs (https://github.com/romanz/electrs).
    fn blockchain_transaction_broadcast_package(&self, params: &[Value]) -> Result<Value> {
        let txhexes: Vec<String> = params
            .get(0)
            .ok_or_else(|| invalid_params("missing transactions"))
            .and_then(|txs| {
                serde_json::from_value(txs.clone())
                    .map_err(|_| invalid_params("non-array transactions"))
            })?;
        let verbose = bool_from_value_or(params.get(1), "verbose", false)?;

        let result = self.query.submit_package(txhexes, None, None)?;
        if let Err(e) = self.sender.try_send(Message::PeriodicUpdate) {
            warn!(
                "failed to issue PeriodicUpdate after broadcast_package: {}",
                e
            );
        }
        Ok(result.into_electrum_response(verbose))
    }

    fn blockchain_transaction_get(&self, params: &[Value]) -> Result<Value> {
        let tx_hash = Txid::from(hash_from_value(params.get(0))?);
        let verbose = match params.get(1) {
            Some(value) => value
                .as_bool()
                .ok_or_else(|| invalid_params("non-bool verbose value"))?,
            None => false,
        };

        // FIXME: implement verbose support
        if verbose {
            bail!("verbose transactions are currently unsupported");
        }

        let rawtx = self
            .query
            .lookup_raw_txn(&tx_hash)
            .chain_err(|| "missing transaction")?;
        Ok(json!(rawtx.to_lower_hex_string()))
    }

    #[trace]
    fn blockchain_transaction_get_merkle(&self, params: &[Value]) -> Result<Value> {
        let txid = Txid::from(hash_from_value(params.get(0))?);
        let height = usize_from_value(params.get(1), "height")?;
        let blockid = self
            .query
            .chain()
            .tx_confirming_block(&txid)
            .ok_or_else(|| "tx not found or is unconfirmed")?;
        if blockid.height != height {
            return Err(invalid_params("invalid confirmation height provided"));
        }
        let (merkle, pos) = get_tx_merkle_proof(self.query.chain(), &txid, &blockid.hash)
            .chain_err(|| "cannot create merkle proof")?;
        Ok(json!({
            "block_height": blockid.height,
            "merkle": merkle,
            "pos": pos
        }))
    }

    fn blockchain_transaction_id_from_pos(&self, params: &[Value]) -> Result<Value> {
        let height = usize_from_value(params.get(0), "height")?;
        let tx_pos = usize_from_value(params.get(1), "tx_pos")?;
        let want_merkle = bool_from_value_or(params.get(2), "merkle", false)?;

        let (txid, merkle) = get_id_from_pos(self.query.chain(), height, tx_pos, want_merkle)?;

        if !want_merkle {
            return Ok(json!(txid));
        }

        Ok(json!({
            "tx_hash": txid,
            "merkle" : merkle
        }))
    }

    #[trace(method = %method)]
    fn handle_command(&mut self, method: &str, params: &[Value], id: &Value) -> Result<Value> {
        let started = Instant::now();

        if method != "server.version" && self.protocol_version.is_none() {
            self.protocol_version = Some(PROTOCOL_MIN);
        }

        let result = match method {
            "blockchain.block.header" => self.blockchain_block_header(&params),
            "blockchain.block.headers" => self.blockchain_block_headers(&params),
            "blockchain.estimatefee" => self.blockchain_estimatefee(&params),
            "blockchain.headers.subscribe" => self.blockchain_headers_subscribe(),
            "blockchain.relayfee" => self.blockchain_relayfee(),
            #[cfg(not(feature = "liquid"))]
            "blockchain.scripthash.get_balance" => self.blockchain_scripthash_get_balance(&params),
            "blockchain.scripthash.get_history" => self.blockchain_scripthash_get_history(&params),
            "blockchain.scripthash.get_mempool" => self.blockchain_scripthash_get_mempool(&params),
            "blockchain.scripthash.listunspent" => self.blockchain_scripthash_listunspent(&params),
            "blockchain.scripthash.subscribe" => self.blockchain_scripthash_subscribe(&params),
            "blockchain.scripthash.unsubscribe" => self.blockchain_scripthash_unsubscribe(&params),
            "blockchain.transaction.broadcast" => self.blockchain_transaction_broadcast(&params),
            "blockchain.transaction.broadcast_package" => {
                self.blockchain_transaction_broadcast_package(&params)
            }
            "blockchain.transaction.get" => self.blockchain_transaction_get(&params),
            "blockchain.transaction.get_merkle" => self.blockchain_transaction_get_merkle(&params),
            "blockchain.transaction.id_from_pos" => {
                self.blockchain_transaction_id_from_pos(&params)
            }
            "mempool.get_fee_histogram" => self.mempool_get_fee_histogram(),
            "server.banner" => self.server_banner(),
            "server.donation_address" => self.server_donation_address(),
            "server.peers.subscribe" => self.server_peers_subscribe(),
            "server.ping" => Ok(Value::Null),
            "server.version" => self.server_version(&params),
            "server.features" => self.server_features(),

            #[cfg(feature = "electrum-discovery")]
            "server.add_peer" => self.server_add_peer(&params),

            &_ => {
                debug!("rpc #{} unknown method {} {:?}", id, method, params);
                self.stats
                    .latency
                    .with_label_values(&["unknown"])
                    .observe(started.elapsed().as_secs_f64());
                return Ok(json_rpc_error(
                    format!("unknown method {}", method),
                    Some(id),
                    JsonRpcV2Error::MethodNotFound,
                ));
            }
        };

        self.stats
            .latency
            .with_label_values(&[method])
            .observe(started.elapsed().as_secs_f64());

        Ok(match result {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
            Err(e) => {
                if let ErrorKind::CheckpointProofBusy(reason) = e.kind() {
                    self.stats
                        .checkpoint_proof_rejects
                        .with_label_values(&[reason])
                        .inc();
                }
                warn!(
                    "rpc #{} {} {:?} failed: {}",
                    id,
                    method,
                    params,
                    e.display_chain()
                );
                json_rpc_error(&e, Some(id), jsonrpc_code(&e))
            }
        })
    }

    #[trace]
    fn update_subscriptions(&mut self) -> Result<Vec<(NotificationKind, Value)>> {
        let timer = self
            .stats
            .latency
            .with_label_values(&["periodic_update"])
            .start_timer();
        let mut result = vec![];
        if self.last_header_entry.is_none() && self.status_hashes.is_empty() {
            self.subscription_snapshot = None;
            return Ok(result);
        }
        let chain = self.query.chain();
        let history_revision = chain.history_revision();
        let tip = if let Some(ref mut last_entry) = self.last_header_entry {
            let entry = chain.best_header();
            let tip = *entry.hash();
            if *last_entry != entry {
                *last_entry = entry;
                let hex_header = serialize_hex(last_entry.header());
                let header = json!({"hex": hex_header, "height": last_entry.height()});
                result.push((
                    NotificationKind::Header,
                    json!({
                    "jsonrpc": "2.0",
                    "method": "blockchain.headers.subscribe",
                    "params": [header]}),
                ));
            }
            tip
        } else {
            chain.best_hash()
        };
        if self.status_hashes.is_empty() {
            self.subscription_snapshot = None;
            return Ok(result);
        }

        // Snapshot before any history queries. Mutations during notification
        // processing remain visible to the next tick, even if this tick saw them.
        let (snapshot, changed) = {
            let mempool = self.query.mempool();
            let snapshot = SubscriptionSnapshot {
                tip,
                history_revision,
                mempool_cursor: mempool.subscription_cursor(),
            };
            let changed = self
                .subscription_snapshot
                .filter(|previous| {
                    previous.tip == tip
                        && previous.history_revision == history_revision
                        && history_revision % 2 == 0
                })
                .and_then(|previous| mempool.subscription_changes_since(previous.mempool_cursor))
                .map(|delta| {
                    // Probe the smaller side. Copy only matches, and release the
                    // mempool lock before reading history or computing statuses.
                    if delta.len() <= self.status_hashes.len() {
                        delta
                            .hashes()
                            .map(Sha256dHash::from_byte_array)
                            .filter(|hash| self.status_hashes.contains_key(hash))
                            .collect::<Vec<_>>()
                    } else {
                        self.status_hashes
                            .keys()
                            .filter(|hash| delta.contains(&hash.to_byte_array()))
                            .copied()
                            .collect()
                    }
                });
            (snapshot, changed)
        };

        let query = self.query.as_ref();
        let txs_limit = self.txs_limit;
        let subscription_checks = &self.stats.subscription_checks;
        let mut check_status =
            |script_hash: &Sha256dHash, subscription: &mut Subscription| -> Result<()> {
                subscription_checks.inc();
                let history_txids = get_history(query, &script_hash[..], txs_limit)?;
                let new_status_hash = get_status_hash(history_txids, query)
                    .map_or(Value::Null, |h| json!(h.to_lower_hex_string()));
                if new_status_hash != subscription.status_hash {
                    result.push((
                        NotificationKind::ScriptHash(*script_hash),
                        json!({
                    "jsonrpc": "2.0",
                    "method": "blockchain.scripthash.subscribe",
                    "params": [script_hash, new_status_hash]}),
                    ));
                    subscription.status_hash = new_status_hash;
                }
                Ok(())
            };
        if let Some(changed) = changed {
            for hash in changed {
                check_status(&hash, self.status_hashes.get_mut(&hash).unwrap())?;
            }
        } else {
            for (hash, subscription) in &mut self.status_hashes {
                check_status(hash, subscription)?;
            }
        }
        self.subscription_snapshot = Some(snapshot);
        timer.observe_duration();
        Ok(result)
    }

    fn log_rpc_event(&self, mut log: Value) {
        let real_ip = self.addr.ip().to_string();
        let ip_to_log = if self.rpc_logging.anonymize_ip {
            hash_ip_with_salt(&self.salt, &real_ip)
        } else {
            real_ip
        };

        log.as_object_mut().unwrap().insert(
            "source".into(),
            json!({
                "ip": ip_to_log,
                "port": self.addr.port(),
            }),
        );
        println!("{}", log);
    }

    #[trace]
    fn handle_replies(&mut self, receiver: Receiver<Message>) -> Result<()> {
        let empty_params = json!([]);
        let stream = Arc::clone(&self.stream);
        let stats = Arc::clone(&self.stats);
        let write_timeout = self.write_timeout;
        let mut response_writer =
            ResponseWriter::new(self.max_response_bytes, Arc::clone(&self.response_budget));
        loop {
            let msg = receiver.recv().chain_err(|| "channel closed")?;
            trace!("RPC {:?}", msg);
            match msg {
                Message::Request(line) => {
                    let request = from_str::<Value>(&line);
                    drop(line);
                    if let Err(error) = &request {
                        warn!("[{}] invalid JSON request: {}", self.addr, error);
                    }
                    write_to_client(
                        &stream,
                        write_timeout,
                        &stats.client_write_timeouts,
                        |writer| {
                            response_writer.send(
                                writer,
                                request,
                                |command| self.handle_value(command, &empty_params),
                                |limit| match limit {
                                    ResponseLimit::PerLine => stats.per_line_overflows.inc(),
                                    ResponseLimit::Global => stats.global_overflows.inc(),
                                },
                            )
                        },
                    )?;
                }
                Message::PeriodicUpdate => {
                    let values = self
                        .update_subscriptions()
                        .chain_err(|| "failed to update subscriptions")?;
                    for (notification, value) in &values {
                        write_to_client(
                            &stream,
                            write_timeout,
                            &stats.client_write_timeouts,
                            |writer| response_writer.send_notification(writer, value),
                        )?;
                        match notification {
                            NotificationKind::Header => stats.header_notifications_sent.inc(),
                            NotificationKind::ScriptHash(script_hash) => {
                                stats.scripthash_notifications_sent.inc();
                                if let Some(subscription) = self.status_hashes.get_mut(script_hash)
                                {
                                    subscription.notifications += 1;
                                }
                            }
                        }
                    }
                }
                Message::Done => return Ok(()),
            }
        }
    }

    fn handle_value(&mut self, cmd: &Value, empty_params: &Value) -> Value {
        let start_time = Instant::now();
        match (
            cmd.get("method"),
            cmd.get("params").unwrap_or_else(|| empty_params),
            cmd.get("id"),
        ) {
            (Some(&Value::String(ref method)), &Value::Array(ref params), Some(ref id)) => {
                let reply = self.handle_command(method, params, id).unwrap_or_else(|e| {
                    json_rpc_error(
                        format!("{} failed: {}", method, e),
                        Some(id),
                        JsonRpcV2Error::InternalError,
                    )
                });

                conditionally_log_rpc_event!(
                    self,
                    json!({
                        "event": "rpc_response",
                        "method": method,
                        "params": if self.rpc_logging.hide_params {
                                Value::Null
                            } else {
                                json!(params)
                            },
                        "request_size": serde_json::to_vec(&cmd).map(|v| v.len()).unwrap_or(0),
                        "response_size": reply.to_string().as_bytes().len(),
                        "duration_micros": start_time.elapsed().as_micros(),
                        "id": id,
                    })
                );

                reply
            }
            _ => {
                warn!("[{}] invalid request: {}", self.addr, cmd);
                json_rpc_error(
                    "invalid request",
                    cmd.get("id"),
                    JsonRpcV2Error::InvalidRequest,
                )
            }
        }
    }

    fn read_bounded_line(reader: &mut BufReader<TcpStream>, max_len: usize) -> Result<Vec<u8>> {
        let mut line = Vec::<u8>::new();
        loop {
            let (done, consumed) = {
                let available = reader.fill_buf().chain_err(|| "failed to read a request")?;
                if available.is_empty() {
                    (true, 0) // EOF
                } else if let Some(pos) = available.iter().position(|&b| b == b'\n') {
                    let new_len = line
                        .len()
                        .checked_add(pos + 1)
                        .ok_or_else(|| "request line length overflow")?;
                    if new_len > max_len {
                        bail!("request line exceeds maximum size of {} bytes", max_len);
                    }
                    line.extend_from_slice(&available[..=pos]);
                    (true, pos + 1)
                } else {
                    let new_len = line
                        .len()
                        .checked_add(available.len())
                        .ok_or_else(|| "request line length overflow")?;
                    if new_len > max_len {
                        bail!("request line exceeds maximum size of {} bytes", max_len);
                    }
                    let take = available.len();
                    line.extend_from_slice(&available[..take]);
                    (false, take)
                }
            };
            reader.consume(consumed);
            if done {
                return Ok(line);
            }
        }
    }

    #[trace]
    fn parse_requests(
        mut reader: BufReader<TcpStream>,
        tx: &SyncSender<Message>,
        max_request_bytes: usize,
    ) -> Result<()> {
        loop {
            let line = Connection::read_bounded_line(&mut reader, max_request_bytes)?;
            if line.is_empty() {
                return Ok(());
            } else {
                if line.starts_with(&[22, 3, 1]) {
                    // (very) naive SSL handshake detection
                    bail!("invalid request - maybe SSL-encrypted data?: {:?}", line)
                }
                match String::from_utf8(line) {
                    Ok(req) => tx
                        .send(Message::Request(req))
                        .chain_err(|| "channel closed")?,
                    Err(err) => {
                        bail!("invalid UTF8: {}", err)
                    }
                }
            }
        }
    }

    fn reader_thread(
        reader: BufReader<TcpStream>,
        tx: SyncSender<Message>,
        max_request_bytes: usize,
    ) -> Result<()> {
        let result = Connection::parse_requests(reader, &tx, max_request_bytes);
        if let Err(e) = tx.send(Message::Done) {
            // The writer already tore the channel down (e.g. after a write
            // error or connection expiry) — expected during teardown races.
            debug!("failed closing channel: {}", e);
        }
        result
    }

    fn start_reader(&self, reader: TcpStream) -> Option<thread::JoinHandle<Result<()>>> {
        let reader = BufReader::new(reader);
        let sender = self.sender.clone();
        let max_request_bytes = self.max_request_bytes;
        match try_spawn_thread("reader", move || {
            Connection::reader_thread(reader, sender, max_request_bytes)
        }) {
            Ok(child) => Some(child),
            Err(e) => {
                warn!(
                    "[{}] failed to spawn the connection reader: {}",
                    self.addr, e
                );
                self.stats
                    .connection_errors
                    .with_label_values(&["spawn_error"])
                    .inc();
                None
            }
        }
    }

    pub fn run(mut self, receiver: Receiver<Message>, reader: TcpStream) {
        let Some(child) = self.start_reader(reader) else {
            let _ = self.stream.shutdown(Shutdown::Both);
            return;
        };
        self.stats.clients.inc();
        conditionally_log_rpc_event!(self, json!({ "event": "connection_established" }));

        if let Err(e) = self.handle_replies(receiver) {
            if matches!(e.kind(), ErrorKind::ClientWriteTimeout) {
                warn!(
                    "[{}] client response write timed out; closing connection",
                    self.addr
                );
            } else if is_disconnect(&e) {
                // client went away mid-exchange (broken pipe / reset) — not actionable
                debug!("[{}] connection closed by client: {}", self.addr, e);
            } else {
                error!(
                    "[{}] connection handling failed: {}",
                    self.addr,
                    e.display_chain().to_string()
                );
            }
        }
        self.stats.clients.dec();
        self.stats
            .subscriptions
            .sub(self.status_hashes.len() as i64);
        for subscription in self.status_hashes.values() {
            subscription.observe_end(&self.stats);
        }

        debug!("[{}] shutting down connection", self.addr);
        conditionally_log_rpc_event!(self, json!({ "event": "connection_closed" }));

        let _ = self.stream.shutdown(Shutdown::Both);
        if let Err(err) = child.join().expect("receiver panicked") {
            if is_disconnect(&err) || is_channel_closed(&err) {
                // Reader failures rooted in a disconnect or in the reply
                // channel tearing down are expected when the socket was shut
                // down under it (client reset or expiry).
                debug!("[{}] receiver closed: {}", self.addr, err);
            } else {
                error!("[{}] receiver failed: {}", self.addr, err);
            }
        }
    }
}

fn connection_lifetime(max_age: Option<Duration>) -> Option<Duration> {
    max_age.and_then(|max_age| {
        let max_secs = max_age.as_secs();
        if max_secs == 0 {
            return None;
        }
        let min_secs = max_secs / 2 + max_secs % 2;
        Some(Duration::from_secs(
            rand::rng().random_range(min_secs..=max_secs),
        ))
    })
}

/// The absolute deadline for a new connection, jittered between 50% and 100% of
/// `max_age`. `None` means the connection never expires — either the max age is
/// disabled, or it is so large that the deadline is not representable.
fn connection_deadline(max_age: Option<Duration>) -> Option<Instant> {
    connection_lifetime(max_age).and_then(|lifetime| Instant::now().checked_add(lifetime))
}

struct Accepted {
    stream: Arc<TcpStream>,
    reader: TcpStream,
    addr: SocketAddr,
}

/// Errors must not panic here or in the connection threads: release builds
/// abort, taking down the whole process.
fn accept_connection(
    listener: &TcpListener,
    connection_errors: &CounterVec,
) -> Option<(TcpStream, TcpStream, SocketAddr)> {
    let (stream, addr) = match listener.accept() {
        Ok(accepted) => accepted,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::Interrupted
            ) =>
        {
            debug!("Electrum accept interrupted: {}", e);
            return None;
        }
        Err(e) => {
            warn!("failed to accept an Electrum connection: {}", e);
            connection_errors.with_label_values(&["accept_error"]).inc();
            thread::sleep(ACCEPT_ERROR_BACKOFF);
            return None;
        }
    };
    if let Err(e) = stream
        .set_nonblocking(false)
        .and_then(|_| stream.set_nodelay(true))
    {
        warn!(
            "[{}] failed to configure the connection socket: {}",
            addr, e
        );
        connection_errors.with_label_values(&["socket_error"]).inc();
        return None;
    }
    match stream.try_clone() {
        Ok(reader) => Some((stream, reader, addr)),
        Err(e) => {
            warn!("[{}] failed to clone the connection socket: {}", addr, e);
            connection_errors.with_label_values(&["socket_error"]).inc();
            drop(stream);
            thread::sleep(ACCEPT_ERROR_BACKOFF);
            None
        }
    }
}

fn electrum_fd_ceiling(percent: u8) -> Option<libc::rlim_t> {
    if percent == 0 {
        return None;
    }
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0
        || limit.rlim_cur == libc::RLIM_INFINITY
    {
        return None;
    }
    Some(limit.rlim_cur.saturating_mul(percent.into()) / 100)
}

/// The kernel hands out the lowest free fd number, so an fd at or above the
/// ceiling means every fd below it is in use; the rest is left for RocksDB, the
/// daemon connection and the REST server.
fn exceeds_fd_ceiling(fds: &[&dyn AsRawFd], ceiling: Option<libc::rlim_t>) -> bool {
    ceiling.is_some_and(|ceiling| {
        fds.iter()
            .any(|fd| fd.as_raw_fd() as libc::rlim_t >= ceiling)
    })
}

/// A connection registered with the reaper: shut `stream` down at `expires_at`.
struct ConnectionExpiry {
    expires_at: Instant,
    addr: SocketAddr,
    // Weak so the reaper never keeps the socket (and its fd) alive after the
    // connection ends on its own before the deadline.
    stream: Weak<TcpStream>,
}

enum ReaperMessage {
    Register(ConnectionExpiry),
    Shutdown,
}

// Ordered by soonest deadline first, so a BinaryHeap acts as a min-heap.
impl Ord for ConnectionExpiry {
    fn cmp(&self, other: &Self) -> Ordering {
        other.expires_at.cmp(&self.expires_at)
    }
}

impl PartialOrd for ConnectionExpiry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ConnectionExpiry {
    fn eq(&self, other: &Self) -> bool {
        self.expires_at == other.expires_at
    }
}

impl Eq for ConnectionExpiry {}

/// Compact the expiry queue once it reaches this many entries.
const REAPER_COMPACT_MIN: usize = 1024;

/// Pending connection expiries, ordered by soonest deadline. Entries for
/// connections that ended before their deadline are dropped by an amortized
/// compaction pass on registration, so the queue stays proportional to the
/// number of live connections even under high connection churn combined with
/// a large max age.
struct ExpiryQueue {
    expiries: BinaryHeap<ConnectionExpiry>,
    compact_at: usize,
}

impl ExpiryQueue {
    fn new() -> ExpiryQueue {
        ExpiryQueue {
            expiries: BinaryHeap::new(),
            compact_at: REAPER_COMPACT_MIN,
        }
    }

    fn register(&mut self, expiry: ConnectionExpiry) {
        self.expiries.push(expiry);
        if self.expiries.len() >= self.compact_at {
            self.expiries.retain(|e| e.stream.strong_count() > 0);
            self.compact_at = REAPER_COMPACT_MIN.max(self.expiries.len() * 2);
        }
    }

    /// Shut down every connection whose deadline has passed.
    fn reap_due(&mut self, now: Instant) {
        while self.expiries.peek().map_or(false, |e| e.expires_at <= now) {
            let expiry = self.expiries.pop().unwrap();
            // A connection that already ended no longer upgrades.
            if let Some(stream) = expiry.stream.upgrade() {
                debug!(
                    "[{}] maximum connection age reached, closing connection",
                    expiry.addr
                );
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.expiries.peek().map(|e| e.expires_at)
    }
}

/// Enforces the maximum connection age for all Electrum RPC connections by
/// shutting each socket down at its absolute deadline. The shutdown unblocks
/// both peer threads even when the writer is stuck in a blocking write to a
/// client that stopped reading, which an in-band expiry check between messages
/// could never catch. Runs until a `Shutdown` message arrives or the
/// registration channel is closed.
fn reap_expired_connections(registrations: Receiver<ReaperMessage>) {
    let mut queue = ExpiryQueue::new();
    loop {
        queue.reap_due(Instant::now());
        let next = match queue.next_deadline() {
            Some(deadline) => {
                registrations.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            }
            None => registrations.recv().map_err(RecvTimeoutError::from),
        };
        match next {
            Ok(ReaperMessage::Register(registration)) => queue.register(registration),
            Ok(ReaperMessage::Shutdown) | Err(RecvTimeoutError::Disconnected) => return,
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

/// True if the error chain is rooted in a client disconnect (broken pipe /
/// connection reset / aborted), which is expected and shouldn't be logged as ERROR.
fn is_disconnect(err: &Error) -> bool {
    use std::io::ErrorKind::*;
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cause {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
            if matches!(
                io_err.kind(),
                BrokenPipe | ConnectionReset | ConnectionAborted | UnexpectedEof
            ) {
                return true;
            }
        }
        cause = e.source();
    }
    false
}

/// True if the error chain is rooted in the reply channel closing, meaning the
/// writer half tore down first (e.g. on connection expiry or a write error)
/// while the reader still had a request in flight — expected during teardown.
fn is_channel_closed(err: &Error) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cause {
        if e.downcast_ref::<mpsc::SendError<Message>>().is_some() {
            return true;
        }
        cause = e.source();
    }
    false
}

#[trace]
fn get_history(
    query: &Query,
    scripthash: &[u8],
    txs_limit: usize,
) -> Result<Vec<(Txid, Option<BlockId>)>> {
    // to avoid silently trunacting history entries, ask for one extra more than the limit and fail if it exists
    let history_txids = query.history_txids(scripthash, txs_limit + 1);
    ensure!(history_txids.len() <= txs_limit, ErrorKind::TooPopular);
    Ok(history_txids)
}

#[derive(Serialize, Debug)]
struct GetHistoryResult {
    #[serde(rename = "tx_hash")]
    txid: Txid,
    height: isize,
    #[serde(skip_serializing_if = "Option::is_none")]
    fee: Option<u64>,
}

#[derive(Debug)]
pub enum Message {
    Request(String),
    PeriodicUpdate,
    Done,
}

pub enum Notification {
    Periodic,
    Exit,
}

pub struct RPC {
    notification: Sender<Notification>,
    server: Option<thread::JoinHandle<()>>, // so we can join the server while dropping this ojbect
}

struct Stats {
    latency: HistogramVec,
    clients: Gauge,
    subscriptions: Gauge,
    per_line_overflows: Counter,
    global_overflows: Counter,
    client_write_timeouts: Counter,
    checkpoint_proof_rejects: CounterVec,
    connection_errors: CounterVec,
    header_notifications_sent: Counter,
    scripthash_notifications_sent: Counter,
    subscription_checks: Counter,
    subscription_notifications: Histogram,
    subscription_lifetime: Histogram,
}

impl RPC {
    fn start_notifier(
        notification: Channel<Notification>,
        senders: Arc<Mutex<Vec<SyncSender<Message>>>>,
        acceptor: Sender<Option<Accepted>>,
    ) {
        spawn_thread("notification", move || {
            for msg in notification.receiver().iter() {
                let mut senders = senders.lock().unwrap();
                match msg {
                    Notification::Periodic => {
                        senders.retain(|sender| {
                            if let Err(TrySendError::Disconnected(_)) =
                                sender.try_send(Message::PeriodicUpdate)
                            {
                                false // drop disconnected clients
                            } else {
                                true
                            }
                        })
                    }
                    Notification::Exit => {
                        if acceptor.send(None).is_err() {
                            warn!("acceptor already shut down before Exit notification");
                        }
                    }
                }
            }
        });
    }

    fn start_acceptor(
        addr: SocketAddr,
        conn_max_age: Option<Duration>,
        reaper: Option<mpsc::Sender<ReaperMessage>>,
        max_fd_usage_percent: u8,
        connection_errors: CounterVec,
    ) -> Channel<Option<Accepted>> {
        let chan = Channel::unbounded();
        let acceptor = chan.sender();
        spawn_thread("acceptor", move || {
            let socket = create_socket(&addr);
            socket.listen(511).expect("setting backlog failed");
            socket
                .set_nonblocking(false)
                .expect("cannot set nonblocking to false");
            let listener = TcpListener::from(socket);

            let fd_ceiling = electrum_fd_ceiling(max_fd_usage_percent);
            match fd_ceiling {
                Some(ceiling) => info!(
                    "Electrum RPC server running on {} (refusing connections at fd {} and above)",
                    addr, ceiling
                ),
                None => info!("Electrum RPC server running on {}", addr),
            }
            let mut refusing = false;
            loop {
                let Some((stream, reader, addr)) = accept_connection(&listener, &connection_errors)
                else {
                    continue;
                };
                if exceeds_fd_ceiling(&[&stream, &reader], fd_ceiling) {
                    if !refusing {
                        refusing = true;
                        warn!(
                            "refusing Electrum connections: over {}% of the fd limit is in use",
                            max_fd_usage_percent
                        );
                    }
                    connection_errors.with_label_values(&["fd_limit"]).inc();
                    continue;
                }
                if refusing {
                    refusing = false;
                    info!("accepting Electrum connections again");
                }
                // Register with the reaper before enqueueing, so the deadline
                // is anchored to the accept and enforced even while the socket
                // waits behind other new connections during an accept burst.
                let stream = Arc::new(stream);
                if let Some(reaper) = &reaper {
                    if let Some(expires_at) = connection_deadline(conn_max_age) {
                        let _ = reaper.send(ReaperMessage::Register(ConnectionExpiry {
                            expires_at,
                            addr,
                            stream: Arc::downgrade(&stream),
                        }));
                    }
                }
                if acceptor
                    .send(Some(Accepted {
                        stream,
                        reader,
                        addr,
                    }))
                    .is_err()
                {
                    break; // receiver dropped, server is shutting down
                }
            }
        });
        chan
    }

    pub fn start(
        config: Arc<Config>,
        query: Arc<Query>,
        metrics: &Metrics,
        salt_rwlock: Arc<RwLock<String>>,
    ) -> RPC {
        // Both type series are created here, so they are exported at 0 from startup.
        let notifications_sent = metrics.counter_vec(
            MetricOpts::new(
                "electrum_notifications_sent_total",
                "Subscription notifications written to Electrum clients, by type",
            ),
            &["type"],
        );
        let stats = Arc::new(Stats {
            latency: metrics.histogram_vec(
                HistogramOpts::new("electrum_rpc", "Electrum RPC latency (seconds)"),
                &["method"],
            ),
            clients: metrics.gauge(MetricOpts::new("electrum_clients", "# of Electrum clients")),
            subscriptions: metrics.gauge(MetricOpts::new(
                "electrum_subscriptions",
                "# of Electrum subscriptions",
            )),
            per_line_overflows: metrics.counter(MetricOpts::new(
                "electrum_per_line_response_overflows",
                "Replies rejected for exceeding the per-line response cap",
            )),
            global_overflows: metrics.counter(MetricOpts::new(
                "electrum_global_response_budget_rejections",
                "Replies rejected because the global response budget was exhausted",
            )),
            client_write_timeouts: metrics.counter(MetricOpts::new(
                "electrum_client_write_timeouts_total",
                "Connections closed because a client response write timed out",
            )),
            checkpoint_proof_rejects: metrics.counter_vec(
                MetricOpts::new(
                    "electrum_checkpoint_proof_rejections_total",
                    "Checkpoint Merkle proof rebuilds refused (by limit reached)",
                ),
                &["reason"],
            ),
            connection_errors: metrics.counter_vec(
                MetricOpts::new(
                    "electrum_connection_errors_total",
                    "Electrum connections refused or dropped before being served, by reason \
                     (fd_limit, accept_error, socket_error, spawn_error)",
                ),
                &["reason"],
            ),
            header_notifications_sent: notifications_sent.with_label_values(&["header"]),
            scripthash_notifications_sent: notifications_sent.with_label_values(&["scripthash"]),
            subscription_checks: metrics.counter(MetricOpts::new(
                "electrum_subscription_checks_total",
                "Scripthash subscription status checks made by periodic updates",
            )),
            subscription_notifications: metrics.histogram(
                HistogramOpts::new(
                    "electrum_subscription_notifications",
                    "Notifications written per scripthash subscription, observed when it ends",
                )
                .buckets(vec![0.0, 1.0, 2.0, 5.0, 10.0, 50.0, 100.0, 1000.0]),
            ),
            subscription_lifetime: metrics.histogram(
                HistogramOpts::new(
                    "electrum_subscription_lifetime_seconds",
                    "Duration of scripthash subscriptions, observed when they end",
                )
                .buckets(vec![
                    1.0, 10.0, 60.0, 300.0, 900.0, 3600.0, 14400.0, 86400.0, 604800.0,
                ]),
            ),
        });
        stats.clients.set(0);
        stats.subscriptions.set(0);
        // Export both reason series at 0 so rate() and alerts see them before the first rejection.
        for reason in ["concurrency", "memory"] {
            stats.checkpoint_proof_rejects.with_label_values(&[reason]);
        }

        let notification = Channel::unbounded();

        let server_features = {
            use crate::chain::genesis_hash;
            // Prefer the genesis block hash actually indexed at height 0 over the
            // hardcoded genesis_hash(): on Liquid testnet/regtest the latter is an
            // all-zero placeholder, and Elements regtest genesis is configurable.
            // `start` runs after the initial sync, so height 0 is already indexed;
            // fall back to genesis_hash() only if it somehow isn't.
            let genesis_hash = query
                .chain()
                .hash_by_height(0)
                .unwrap_or_else(|| genesis_hash(config.network_type));
            Arc::new(ServerFeatures {
                hosts: config.electrum_public_hosts.clone().unwrap_or_default(),
                server_version: format!("electrs-esplora {}", ELECTRS_VERSION),
                genesis_hash,
                protocol_min: PROTOCOL_VERSION,
                protocol_max: PROTOCOL_VERSION,
                hash_function: "sha256".into(),
                pruning: None,
            })
        };

        // Discovery is enabled when electrum-public-hosts is set
        #[cfg(feature = "electrum-discovery")]
        let discovery = config.electrum_public_hosts.as_ref().map(|_hosts| {
            let discovery = Arc::new(DiscoveryManager::new(
                config.network_type,
                server_features.as_ref().clone(),
                PROTOCOL_VERSION,
                config.electrum_announce,
                config.tor_proxy,
            ));
            DiscoveryManager::spawn_jobs_thread(Arc::clone(&discovery));
            discovery
        });

        let rpc_addr = config.electrum_rpc_addr;
        let txs_limit = config.electrum_txs_limit;
        let subscription_limit = config.electrum_subscription_limit;
        let max_request_bytes = config.electrum_rpc_max_request_num_bytes;
        let max_response_bytes = config.electrum_rpc_max_response_num_bytes;
        let write_timeout = config.electrum_rpc_write_timeout;
        let response_budget = ResponseBudget::new(config.electrum_rpc_global_response_budget_bytes);
        let checkpoint_proof_concurrency_limit = config.electrum_checkpoint_proof_concurrency_limit;
        let conn_max_age = config.electrum_rpc_conn_max_age;
        let max_fd_usage_percent = config.electrum_rpc_max_fd_usage_percent;

        warn_limits(max_request_bytes, max_response_bytes, txs_limit);

        RPC {
            notification: notification.sender(),
            server: Some(spawn_thread("rpc", move || {
                let senders = Arc::new(Mutex::new(Vec::<SyncSender<Message>>::new()));

                // The reaper enforces the maximum connection age. It is
                // stopped with an explicit Shutdown message below, since the
                // acceptor's sender clone can outlive this thread (the
                // acceptor stays blocked in accept() during shutdown).
                let reaper = conn_max_age.map(|_| {
                    let (sender, receiver) = mpsc::channel();
                    let handle = spawn_thread("reaper", move || reap_expired_connections(receiver));
                    (sender, handle)
                });

                let acceptor = RPC::start_acceptor(
                    rpc_addr,
                    conn_max_age,
                    reaper.as_ref().map(|(sender, _)| sender.clone()),
                    max_fd_usage_percent,
                    stats.connection_errors.clone(),
                );
                RPC::start_notifier(notification, senders.clone(), acceptor.sender());

                let mut threads = HashMap::new();
                let (garbage_sender, garbage_receiver) = crossbeam_channel::unbounded();

                while let Some(Accepted {
                    stream,
                    reader,
                    addr,
                }) = acceptor.receiver().recv().unwrap()
                {
                    // explicitly scope the shadowed variables for the new thread
                    let query = Arc::clone(&query);
                    let response_budget = Arc::clone(&response_budget);
                    let stats = Arc::clone(&stats);
                    let garbage_sender = garbage_sender.clone();
                    let rpc_logging = config.rpc_logging.clone();
                    #[cfg(feature = "electrum-discovery")]
                    let discovery = discovery.clone();
                    let server_features = Arc::clone(&server_features);

                    let (sender, receiver) = mpsc::sync_channel(10);
                    let notifier_sender = sender.clone();
                    let spawn_errors = stats.connection_errors.with_label_values(&["spawn_error"]);

                    let salt = salt_rwlock.read().unwrap().clone();

                    let spawned = try_spawn_thread("peer", move || {
                        debug!("[{}] connected peer", addr);
                        let conn = Connection::new(
                            query,
                            stream,
                            addr,
                            sender,
                            stats,
                            txs_limit,
                            subscription_limit,
                            max_request_bytes,
                            max_response_bytes,
                            write_timeout,
                            response_budget,
                            checkpoint_proof_concurrency_limit,
                            server_features,
                            #[cfg(feature = "electrum-discovery")]
                            discovery,
                            rpc_logging,
                            salt,
                        );
                        conn.run(receiver, reader);
                        debug!("[{}] disconnected peer", addr);
                        let _ = garbage_sender.send(std::thread::current().id());
                    });

                    match spawned {
                        Ok(spawned) => {
                            senders.lock().unwrap().push(notifier_sender);
                            trace!("[{}] spawned {:?}", addr, spawned.thread().id());
                            threads.insert(spawned.thread().id(), spawned);
                        }
                        Err(e) => {
                            warn!("[{}] failed to spawn a connection thread: {}", addr, e);
                            spawn_errors.inc();
                        }
                    }
                    while let Ok(id) = garbage_receiver.try_recv() {
                        if let Some(thread) = threads.remove(&id) {
                            trace!("[{}] joining {:?}", addr, id);
                            if let Err(error) = thread.join() {
                                error!("failed to join {:?}: {:?}", id, error);
                            }
                        }
                    }
                }

                trace!("closing {} RPC connections", senders.lock().unwrap().len());
                for sender in senders.lock().unwrap().iter() {
                    let _ = sender.send(Message::Done);
                }

                for (id, thread) in threads {
                    trace!("joining {:?}", id);
                    if let Err(error) = thread.join() {
                        error!("failed to join {:?}: {:?}", id, error);
                    }
                }

                trace!("RPC connections are closed");

                if let Some((sender, handle)) = reaper {
                    let _ = sender.send(ReaperMessage::Shutdown);
                    handle.join().expect("reaper panicked");
                    trace!("reaper stopped");
                }
            })),
        }
    }

    pub fn notify(&self) {
        self.notification.send(Notification::Periodic).unwrap();
    }
}

impl Drop for RPC {
    fn drop(&mut self) {
        trace!("stop accepting new RPCs");
        self.notification.send(Notification::Exit).unwrap();
        if let Some(handle) = self.server.take() {
            handle.join().unwrap();
        }
        trace!("RPC server is stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_hash_ip_with_salt() {
        // SHA-256("test_salt" || "127.0.0.1")
        let result = hash_ip_with_salt("test_salt", "127.0.0.1");
        assert_eq!(
            result,
            "d474826bbd126d38bdfb1e61bf727a2d9a306ea1645071faf2638cc3891a2b30"
        );
    }

    #[test]
    fn negotiate_version_picks_the_highest_common_version() {
        let v = |s: &str| s.parse::<ProtocolVersion>().unwrap();
        let negotiate = |client: Value, max: &str| negotiate_version(Some(&client), v(max)).ok();
        assert_eq!(negotiate_version(None, v("1.6")).ok(), Some(v("1.4")));
        assert_eq!(negotiate(json!("1.4"), "1.6"), Some(v("1.4")));
        assert_eq!(negotiate(json!(["1.4", "1.6"]), "1.6"), Some(v("1.6")));
        assert_eq!(negotiate(json!(["1.4", "1.6"]), "1.4"), Some(v("1.4")));
        assert_eq!(negotiate(json!(["1.5", "1.7"]), "1.6"), Some(v("1.6")));
        assert_eq!(negotiate(json!(["1.5", "1.6"]), "1.4"), None);
        assert_eq!(negotiate(json!("1.3"), "1.6"), None);
        assert_eq!(negotiate(json!("abc"), "1.6"), None);
        assert_eq!(negotiate(json!(["1.4"]), "1.6"), None);
    }

    fn tracking(count: usize) -> HashMap<Sha256dHash, Value> {
        (0..count)
            .map(|i| (scripthash(i as u64), Value::Null))
            .collect()
    }

    fn scripthash(seed: u64) -> Sha256dHash {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&seed.to_le_bytes());
        Sha256dHash::from_byte_array(bytes)
    }

    #[test]
    fn subscription_limit_of_zero_is_unlimited() {
        let tracked = tracking(1_000);
        assert!(subscription_allowed(&tracked, &scripthash(200), 0));
    }

    #[test]
    fn subscription_allowed_below_the_limit() {
        let tracked = tracking(3);
        assert!(subscription_allowed(&tracked, &scripthash(200), 4));
    }

    #[test]
    fn new_subscription_refused_at_the_limit() {
        let tracked = tracking(4);
        assert!(!subscription_allowed(&tracked, &scripthash(200), 4));
        assert!(!subscription_allowed(&tracked, &scripthash(200), 2));
    }

    #[test]
    fn resubscribing_to_a_tracked_scripthash_is_allowed_at_the_limit() {
        let tracked = tracking(4);
        assert!(subscription_allowed(&tracked, &scripthash(0), 4));
        assert!(subscription_allowed(&tracked, &scripthash(3), 4));
    }

    #[test]
    fn too_many_subscriptions_is_a_bad_request() {
        let error = ErrorKind::TooManySubscriptions(4).into();
        assert!(jsonrpc_code(&error) == JsonRpcV2Error::BadRequest);
        assert_eq!(jsonrpc_code(&error).into_i16(), 1);
    }

    #[test]
    fn checkpoint_proof_busy_is_a_daemon_error() {
        for reason in ["concurrency", "memory"] {
            let error = ErrorKind::CheckpointProofBusy(reason).into();
            assert!(jsonrpc_code(&error) == JsonRpcV2Error::DaemonError);
            assert_eq!(jsonrpc_code(&error).into_i16(), 2);
        }
    }

    #[test]
    fn connection_lifetime_is_disabled_without_max_age() {
        assert_eq!(connection_lifetime(None), None);
        assert_eq!(connection_lifetime(Some(Duration::ZERO)), None);
    }

    #[test]
    fn connection_lifetime_is_jittered_up_to_max_age() {
        let max_age = Duration::from_secs(3_600);
        for _ in 0..100 {
            let lifetime = connection_lifetime(Some(max_age)).unwrap();
            assert!(lifetime >= Duration::from_secs(1_800));
            assert!(lifetime <= max_age);
        }
    }

    #[test]
    fn connection_expiry_does_not_overflow() {
        // A max age too large to be representable as a deadline must mean
        // "never expires", not a panic.
        assert_eq!(
            connection_deadline(Some(Duration::from_secs(u64::MAX))),
            None
        );
        assert_eq!(connection_deadline(None), None);
        assert!(connection_deadline(Some(Duration::from_secs(3_600))).is_some());
    }

    #[test]
    fn fd_ceiling_is_disabled_by_zero_percent() {
        assert_eq!(electrum_fd_ceiling(0), None);
    }

    #[test]
    fn fd_ceiling_is_a_share_of_the_fd_limit() {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
            0
        );
        if limit.rlim_cur != libc::RLIM_INFINITY {
            let limit = limit.rlim_cur;
            assert_eq!(electrum_fd_ceiling(100), Some(limit));
            assert_eq!(electrum_fd_ceiling(50), Some(limit / 2));
        }
    }

    #[test]
    fn connection_is_refused_when_either_fd_reaches_the_ceiling() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let stream = listener.accept().unwrap().0;
        let reader = stream.try_clone().unwrap();
        let low = stream.as_raw_fd().min(reader.as_raw_fd());
        let high = stream.as_raw_fd().max(reader.as_raw_fd());
        let fds: [&dyn AsRawFd; 2] = [&stream, &reader];

        assert!(!exceeds_fd_ceiling(&fds, None));
        assert!(!exceeds_fd_ceiling(&fds, Some(high as libc::rlim_t + 1)));
        assert!(
            exceeds_fd_ceiling(&fds, Some(high as libc::rlim_t)),
            "clone at the ceiling"
        );
        assert!(
            exceeds_fd_ceiling(&fds, Some(low as libc::rlim_t)),
            "both at or above"
        );
        drop(client);
    }

    /// Spawn a reaper and register `stream` to expire at `expires_at`.
    fn spawn_reaper(stream: &Arc<TcpStream>, expires_at: Instant) -> mpsc::Sender<ReaperMessage> {
        let (registrations, receiver) = mpsc::channel();
        thread::spawn(move || reap_expired_connections(receiver));
        registrations
            .send(ReaperMessage::Register(ConnectionExpiry {
                expires_at,
                addr: stream.peer_addr().unwrap(),
                stream: Arc::downgrade(stream),
            }))
            .unwrap();
        registrations
    }

    #[test]
    fn reaper_stops_on_shutdown_message() {
        let (registrations, receiver) = mpsc::channel();
        let reaper = thread::spawn(move || reap_expired_connections(receiver));
        // A pending far-future registration must not delay the shutdown.
        registrations
            .send(ReaperMessage::Register(ConnectionExpiry {
                expires_at: Instant::now() + Duration::from_secs(3_600),
                addr: "127.0.0.1:1".parse().unwrap(),
                stream: std::sync::Weak::new(),
            }))
            .unwrap();
        registrations.send(ReaperMessage::Shutdown).unwrap();
        reaper.join().unwrap();
    }

    #[test]
    fn reaper_closes_connection_of_client_that_stops_reading() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // A client that never reads its socket: writes towards it fill the
        // kernel buffers and then block indefinitely.
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let stream = Arc::new(listener.accept().unwrap().0);

        let started = Instant::now();
        let expires_at = started + Duration::from_millis(200);
        let _registrations = spawn_reaper(&stream, expires_at);

        let (done_sender, done_receiver) = mpsc::channel();
        let writer = Arc::clone(&stream);
        thread::spawn(move || {
            let chunk = [0u8; 1 << 20];
            while (&*writer).write_all(&chunk).is_ok() {}
            let _ = done_sender.send(());
        });

        // The blocked write must be forced to fail at the deadline, not linger
        // for as long as the client keeps the socket open.
        done_receiver
            .recv_timeout(Duration::from_secs(30))
            .expect("writer stayed blocked past the connection deadline");
        assert!(started.elapsed() >= Duration::from_millis(200));
        drop(client);
    }

    #[test]
    fn reaper_queue_drops_entries_of_finished_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (live_stream, addr) = listener.accept().unwrap();
        let live_stream = Arc::new(live_stream);

        // A Weak whose connection already ended (strong count is zero).
        let dead = {
            let stream = Arc::new(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            Arc::downgrade(&stream)
        };

        // Far-future deadlines: without compaction, the entries below would
        // all sit in the queue until the deadline no matter that their
        // connections are long gone.
        let expires_at = Instant::now() + Duration::from_secs(3_600);
        let mut queue = ExpiryQueue::new();
        for _ in 0..(REAPER_COMPACT_MIN - 1) {
            queue.register(ConnectionExpiry {
                expires_at,
                addr,
                stream: dead.clone(),
            });
        }
        // This registration reaches the compaction threshold, so the pass runs
        // with both the dead entries and this live one in the queue.
        queue.register(ConnectionExpiry {
            expires_at,
            addr,
            stream: Arc::downgrade(&live_stream),
        });

        // Compaction dropped the dead entries and kept the live one.
        assert_eq!(queue.expiries.len(), 1);
        assert!(queue.expiries.peek().unwrap().stream.upgrade().is_some());
    }

    #[test]
    fn reply_channel_teardown_is_not_logged_as_error() {
        let (sender, receiver) = mpsc::sync_channel(1);
        drop(receiver);
        let err: Error = sender
            .send(Message::Done)
            .chain_err(|| "channel closed")
            .unwrap_err();
        assert!(is_channel_closed(&err));
        assert!(!is_channel_closed(&"unrelated".into()));
    }

    #[test]
    fn reaper_does_not_keep_finished_connections_alive() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let stream = Arc::new(listener.accept().unwrap().0);

        let weak = Arc::downgrade(&stream);
        let _registrations = spawn_reaper(&stream, Instant::now() + Duration::from_secs(3_600));

        // The reaper holds only a Weak: once the connection is done with the
        // stream, the socket must close immediately instead of staying open
        // (leaking the fd) until the deadline.
        drop(stream);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn read_bounded_line_reads_a_normal_line() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        client.write_all(b"hello world\n").unwrap();
        let line = Connection::read_bounded_line(&mut reader, 1024).unwrap();
        assert_eq!(line, b"hello world\n");
    }

    #[test]
    fn read_bounded_line_rejects_a_line_without_a_newline_past_the_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        // Stream well past the limit with no '\n': the never-terminated-line
        // OOM this guards against.
        let chunk = [b'A'; 4096];
        let writer = thread::spawn(move || {
            for _ in 0..64 {
                if client.write_all(&chunk).is_err() {
                    break;
                }
            }
        });

        let err = Connection::read_bounded_line(&mut reader, 1024).unwrap_err();
        assert!(err.to_string().contains("exceeds maximum size"));
        let _ = writer.join();
    }

    #[test]
    fn read_bounded_line_rejects_a_line_whose_terminating_newline_arrives_over_the_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        // The '\n' lands in the same fill_buf() chunk that pushes the
        // accumulated line past the limit, so `done` is true on the very
        // iteration where the size check must fire.
        let mut payload = vec![b'A'; 2048];
        payload.push(b'\n');
        client.write_all(&payload).unwrap();

        let err = Connection::read_bounded_line(&mut reader, 1024).unwrap_err();
        assert!(err.to_string().contains("exceeds maximum size"));
    }

    #[test]
    fn read_bounded_line_returns_empty_on_immediate_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        drop(client);
        let line = Connection::read_bounded_line(&mut reader, 1024).unwrap();
        assert!(line.is_empty());
    }

    #[test]
    fn read_bounded_line_returns_partial_line_on_eof_without_newline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        client.write_all(b"no newline here").unwrap();
        drop(client);

        let line = Connection::read_bounded_line(&mut reader, 1024).unwrap();
        assert_eq!(line, b"no newline here");
    }

    #[test]
    fn read_bounded_line_accepts_a_line_exactly_at_the_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        let payload = vec![b'A'; 1024];
        client.write_all(&payload).unwrap();
        drop(client);

        let line = Connection::read_bounded_line(&mut reader, 1024).unwrap();
        assert_eq!(line, payload);
    }

    #[test]
    fn read_bounded_line_rejects_a_single_chunk_exceeding_a_small_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        // A single write, well within the reader's default 8KiB buffer, that
        // still lands entirely in one fill_buf() call and exceeds a limit
        // much smaller than that buffer.
        let payload = vec![b'A'; 500];
        client.write_all(&payload).unwrap();

        let err = Connection::read_bounded_line(&mut reader, 100).unwrap_err();
        assert!(err.to_string().contains("exceeds maximum size"));
    }

    #[test]
    fn read_bounded_line_handles_unlimited_max_len_split_across_writes() {
        // max_len == usize::MAX is what a configured value of 0 ("unlimited")
        // maps to. Splitting the request and its terminating newline across
        // separate writes forces at least one fill_buf() call to return a
        // newline-less chunk, which used to compute `max_len + 1` and
        // overflow.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut reader = BufReader::new(listener.accept().unwrap().0);

        client.write_all(b"server.ping").unwrap();
        thread::sleep(Duration::from_millis(50));
        client.write_all(b"\n").unwrap();

        let line = Connection::read_bounded_line(&mut reader, usize::MAX).unwrap();
        assert_eq!(line, b"server.ping\n");
    }
}
