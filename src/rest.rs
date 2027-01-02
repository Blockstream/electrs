use crate::chain::{
    address, BlockHash, Network, OutPoint, Script, Sequence, Transaction, TxIn, TxMerkleNode,
    TxOut, Txid,
};
use crate::config::Config;
use crate::errors;
use crate::metrics::{Gauge, HistogramOpts, HistogramVec, MetricOpts, Metrics};
use crate::new_index::{compute_script_hash, Mempool, Query, SpendingInput, Utxo, MAX_PACKAGE_TXS};
#[cfg(feature = "liquid")]
use crate::new_index::{AssetLookup, AssetRegistryStatus};
#[cfg(feature = "liquid")]
use crate::util::optional_value_for_newer_blocks;
use crate::util::{
    create_socket, electrum_merkle, extract_tx_prevouts, get_innerscripts, get_tx_fee, has_prevout,
    is_coinbase, BlockHeaderMeta, BlockId, FullHash, ScriptToAddr, ScriptToAsm, TransactionStatus,
    DEFAULT_BLOCKHASH,
};
#[cfg(not(feature = "liquid"))]
use bitcoin::consensus::encode;

use bitcoin::hashes::FromSliceError as HashError;
use bitcoin::hex::{self, DisplayHex, FromHex, HexToBytesIter};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::server::conn::http1::Builder as ServerBuilder;
use hyper::{body::Bytes, service::service_fn, Method, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::oneshot;

use std::pin::pin;
use std::str::FromStr;
use std::{fs, time};

use electrs_macros::trace;

#[cfg(feature = "liquid")]
use {
    crate::elements::{
        ebcompact::*, peg::PegoutValue, AssetSearchFilters, AssetSorting, IssuanceValue,
        LiquidAsset, RegistryError,
    },
    elements::{encode, secp256k1_zkp as zkp, AssetId},
};

use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::num::ParseIntError;
use std::os::unix::fs::FileTypeExt;
use std::sync::{Arc, Mutex};
use std::thread;
use url::form_urlencoded;

const CHAIN_TXS_PER_PAGE: usize = 25;
const MAX_MEMPOOL_TXS: usize = 50;
const BLOCK_LIMIT: usize = 10;
const ADDRESS_SEARCH_LIMIT: usize = 10;

const REQUEST_HEADER_TIMEOUT: time::Duration = time::Duration::from_secs(10);
const REQUEST_BODY_TIMEOUT: time::Duration = time::Duration::from_secs(30);
const MAX_BODY_SIZE: usize = 1_000_000;

#[cfg(feature = "liquid")]
const ASSETS_PER_PAGE: usize = 25;
#[cfg(feature = "liquid")]
const ASSETS_MAX_PER_PAGE: usize = 100;
#[cfg(feature = "liquid")]
const START_OF_LIQUID_DISCOUNT_CT_POLICY: u32 = 1734120000; // Friday, December 13, 2024, 20:00 GMT

const TTL_LONG: u32 = 157_784_630; // ttl for static resources (5 years)
const TTL_SHORT: u32 = 10; // ttl for volatie resources
const TTL_MEMPOOL_RECENT: u32 = 5; // ttl for GET /mempool/recent
#[cfg(feature = "liquid")]
const LOCAL_INDEX_RETRY_AFTER_SECS: u32 = 10;
const CONF_FINAL: usize = 10; // reorgs deeper than this are considered unlikely

/// Route label for requests that matched no route: unknown paths, and requests rejected
/// before dispatch (body too large, body timeout). Their status tells them apart.
const ROUTE_UNKNOWN: &str = "unknown";

#[derive(Serialize, Deserialize)]
struct BlockValue {
    id: BlockHash,
    height: u32,
    version: u32,
    timestamp: u32,
    tx_count: u32,
    size: u32,
    weight: u64,
    merkle_root: TxMerkleNode,
    previousblockhash: Option<BlockHash>,
    mediantime: u32,

    #[cfg(not(feature = "liquid"))]
    nonce: u32,
    #[cfg(not(feature = "liquid"))]
    bits: bitcoin::pow::CompactTarget,
    #[cfg(not(feature = "liquid"))]
    difficulty: f64,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    ext: Option<elements::BlockExtData>,
}

impl BlockValue {
    #[cfg_attr(feature = "liquid", allow(unused_variables))]
    fn new(blockhm: BlockHeaderMeta) -> Self {
        let header = blockhm.header_entry.header();
        BlockValue {
            id: header.block_hash(),
            height: blockhm.header_entry.height() as u32,
            #[cfg(not(feature = "liquid"))]
            version: header.version.to_consensus() as u32,
            #[cfg(feature = "liquid")]
            version: header.version,
            timestamp: header.time,
            tx_count: blockhm.meta.tx_count,
            size: blockhm.meta.size,
            weight: blockhm.meta.weight as u64,
            merkle_root: header.merkle_root,
            previousblockhash: if header.prev_blockhash != *DEFAULT_BLOCKHASH {
                Some(header.prev_blockhash)
            } else {
                None
            },
            mediantime: blockhm.mtp,

            #[cfg(not(feature = "liquid"))]
            bits: header.bits,
            #[cfg(not(feature = "liquid"))]
            nonce: header.nonce,
            #[cfg(not(feature = "liquid"))]
            difficulty: header.difficulty_float(),

            #[cfg(feature = "liquid")]
            ext: Some(header.ext.clone()),
        }
    }
}

#[derive(Serialize)]
struct TransactionValue {
    txid: Txid,
    version: u32,
    locktime: u32,
    vin: Vec<TxInValue>,
    vout: Vec<TxOutValue>,
    size: u32,
    weight: u64,
    fee: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<TransactionStatus>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    discount_vsize: Option<usize>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    discount_weight: Option<usize>,
}

impl TransactionValue {
    fn new(
        tx: Transaction,
        blockid: Option<BlockId>,
        txos: &HashMap<OutPoint, TxOut>,
        config: &Config,
    ) -> Self {
        let prevouts = extract_tx_prevouts(&tx, &txos, true);
        let vins: Vec<TxInValue> = tx
            .input
            .iter()
            .enumerate()
            .map(|(index, txin)| {
                TxInValue::new(txin, prevouts.get(&(index as u32)).cloned(), config)
            })
            .collect();
        let vouts: Vec<TxOutValue> = tx
            .output
            .iter()
            .map(|txout| TxOutValue::new(txout, config))
            .collect();

        let fee = get_tx_fee(&tx, &prevouts, config.network_type);

        let weight = tx.weight();
        #[cfg(not(feature = "liquid"))] // rust-bitcoin has a wrapper Weight type
        let weight = weight.to_wu();

        TransactionValue {
            txid: tx.compute_txid(),
            #[cfg(not(feature = "liquid"))]
            version: tx.version.0 as u32,
            #[cfg(feature = "liquid")]
            version: tx.version as u32,
            locktime: tx.lock_time.to_consensus_u32(),
            vin: vins,
            vout: vouts,
            size: tx.total_size() as u32,
            weight: weight as u64,
            fee,
            status: Some(TransactionStatus::from(blockid)),

            #[cfg(feature = "liquid")]
            discount_vsize: optional_value_for_newer_blocks(
                blockid,
                START_OF_LIQUID_DISCOUNT_CT_POLICY,
                tx.discount_vsize(),
            ),

            #[cfg(feature = "liquid")]
            discount_weight: optional_value_for_newer_blocks(
                blockid,
                START_OF_LIQUID_DISCOUNT_CT_POLICY,
                tx.discount_weight(),
            ),
        }
    }
}

#[derive(Serialize, Clone)]
struct TxInValue {
    txid: Txid,
    vout: u32,
    prevout: Option<TxOutValue>,
    scriptsig: Script,
    scriptsig_asm: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    witness: Option<Vec<String>>,
    is_coinbase: bool,
    sequence: Sequence,

    #[serde(skip_serializing_if = "Option::is_none")]
    inner_redeemscript_asm: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inner_witnessscript_asm: Option<String>,

    #[cfg(feature = "liquid")]
    is_pegin: bool,
    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    issuance: Option<IssuanceValue>,
}

impl TxInValue {
    fn new(txin: &TxIn, prevout: Option<&TxOut>, config: &Config) -> Self {
        let witness = &txin.witness;
        #[cfg(feature = "liquid")]
        let witness = &witness.script_witness;

        let witness = if !witness.is_empty() {
            Some(
                witness
                    .iter()
                    .map(DisplayHex::to_lower_hex_string)
                    .collect(),
            )
        } else {
            None
        };

        let is_coinbase = is_coinbase(&txin);

        let innerscripts = prevout.map(|prevout| get_innerscripts(&txin, &prevout));

        TxInValue {
            txid: txin.previous_output.txid,
            vout: txin.previous_output.vout,
            prevout: prevout.map(|prevout| TxOutValue::new(prevout, config)),
            scriptsig_asm: txin.script_sig.to_asm(),
            witness,

            inner_redeemscript_asm: innerscripts
                .as_ref()
                .and_then(|i| i.redeem_script.as_ref())
                .map(ScriptToAsm::to_asm),
            inner_witnessscript_asm: innerscripts
                .as_ref()
                .and_then(|i| i.witness_script.as_ref())
                .map(ScriptToAsm::to_asm),

            is_coinbase,
            sequence: txin.sequence,
            #[cfg(feature = "liquid")]
            is_pegin: txin.is_pegin,
            #[cfg(feature = "liquid")]
            issuance: if txin.has_issuance() {
                Some(IssuanceValue::from(txin))
            } else {
                None
            },

            scriptsig: txin.script_sig.clone(),
        }
    }
}

#[derive(Serialize, Clone)]
struct TxOutValue {
    scriptpubkey: Script,
    scriptpubkey_asm: String,
    scriptpubkey_type: String,

    #[serde(skip_serializing_if = "Option::is_none")]
    scriptpubkey_address: Option<String>,

    #[cfg(not(feature = "liquid"))]
    value: u64,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<u64>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    valuecommitment: Option<zkp::PedersenCommitment>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    asset: Option<AssetId>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    assetcommitment: Option<zkp::Generator>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pegout: Option<PegoutValue>,
}

impl TxOutValue {
    fn new(txout: &TxOut, config: &Config) -> Self {
        #[cfg(not(feature = "liquid"))]
        let value = txout.value.to_sat();
        #[cfg(feature = "liquid")]
        let value = txout.value.explicit();

        #[cfg(not(feature = "liquid"))]
        let is_fee = false;
        #[cfg(feature = "liquid")]
        let is_fee = txout.is_fee();

        let script = &txout.script_pubkey;
        let script_asm = script.to_asm();
        let script_addr = script.to_address_str(config.network_type);

        // TODO should the following something to put inside rust-elements lib?
        let script_type = if is_fee {
            "fee"
        } else if script.is_empty() {
            "empty"
        } else if script.is_op_return() {
            "op_return"
        } else if script.is_p2pk() {
            "p2pk"
        } else if script.is_p2pkh() {
            "p2pkh"
        } else if script.is_p2sh() {
            "p2sh"
        } else if script.is_p2wpkh() {
            "v0_p2wpkh"
        } else if script.is_p2wsh() {
            "v0_p2wsh"
        } else if script.is_p2tr() {
            "v1_p2tr"
        } else if script.is_op_return() {
            "provably_unspendable"
        } else {
            "unknown"
        };

        #[cfg(feature = "liquid")]
        let pegout = PegoutValue::from_txout(txout, config.network_type, config.parent_network);

        TxOutValue {
            scriptpubkey: script.clone(),
            scriptpubkey_asm: script_asm,
            scriptpubkey_address: script_addr,
            scriptpubkey_type: script_type.to_string(),
            value,
            #[cfg(feature = "liquid")]
            valuecommitment: txout.value.commitment(),
            #[cfg(feature = "liquid")]
            asset: txout.asset.explicit(),
            #[cfg(feature = "liquid")]
            assetcommitment: txout.asset.commitment(),
            #[cfg(feature = "liquid")]
            pegout,
        }
    }
}

#[derive(Serialize)]
struct UtxoValue {
    txid: Txid,
    vout: u32,
    status: TransactionStatus,

    #[cfg(not(feature = "liquid"))]
    value: u64,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<u64>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    valuecommitment: Option<zkp::PedersenCommitment>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    asset: Option<AssetId>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    assetcommitment: Option<zkp::Generator>,

    // nonces are never explicit
    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    noncecommitment: Option<zkp::PublicKey>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    surjection_proof: Option<zkp::SurjectionProof>,

    #[cfg(feature = "liquid")]
    #[serde(skip_serializing_if = "Option::is_none")]
    range_proof: Option<zkp::RangeProof>,
}
impl From<Utxo> for UtxoValue {
    fn from(utxo: Utxo) -> Self {
        UtxoValue {
            txid: utxo.txid,
            vout: utxo.vout,
            status: TransactionStatus::from(utxo.confirmed),

            #[cfg(not(feature = "liquid"))]
            value: utxo.value,

            #[cfg(feature = "liquid")]
            value: utxo.value.explicit(),
            #[cfg(feature = "liquid")]
            valuecommitment: utxo.value.commitment(),
            #[cfg(feature = "liquid")]
            asset: utxo.asset.explicit(),
            #[cfg(feature = "liquid")]
            assetcommitment: utxo.asset.commitment(),
            #[cfg(feature = "liquid")]
            noncecommitment: utxo.nonce.commitment(),
            #[cfg(feature = "liquid")]
            surjection_proof: utxo.witness.surjection_proof.map(|p| *p),
            #[cfg(feature = "liquid")]
            range_proof: utxo.witness.rangeproof.map(|p| *p),
        }
    }
}

#[derive(Serialize)]
struct SpendingValue {
    spent: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    txid: Option<Txid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    vin: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<TransactionStatus>,
}
impl From<SpendingInput> for SpendingValue {
    fn from(spend: SpendingInput) -> Self {
        SpendingValue {
            spent: true,
            txid: Some(spend.txid),
            vin: Some(spend.vin),
            status: Some(TransactionStatus::from(spend.confirmed)),
        }
    }
}
impl Default for SpendingValue {
    fn default() -> Self {
        SpendingValue {
            spent: false,
            txid: None,
            vin: None,
            status: None,
        }
    }
}

fn ttl_by_depth(height: Option<usize>, query: &Query) -> u32 {
    height.map_or(TTL_SHORT, |height| {
        ttl_by_confirmations(query.chain().best_height(), height)
    })
}

fn ttl_by_confirmations(best_height: usize, height: usize) -> u32 {
    if best_height.saturating_sub(height) >= CONF_FINAL {
        TTL_LONG
    } else {
        TTL_SHORT
    }
}

// Own the mempool data needed by a response. Chain IO and response construction
// happen after capture returns and releases the read guard.
struct MempoolTxs {
    txs: Vec<(Transaction, Option<BlockId>)>,
    prevouts: HashMap<OutPoint, TxOut>,
}

impl MempoolTxs {
    fn capture(query: &Query, select: impl FnOnce(&Mempool) -> Vec<Transaction>) -> Self {
        let mempool = query.mempool();
        let txs: Vec<_> = select(&mempool).into_iter().map(|tx| (tx, None)).collect();
        let prevouts = txs
            .iter()
            .flat_map(|(tx, _)| &tx.input)
            .filter(|txin| has_prevout(txin))
            .filter_map(|txin| {
                mempool
                    .lookup_txo(&txin.previous_output)
                    .map(|txout| (txin.previous_output, txout))
            })
            .collect();
        Self { txs, prevouts }
    }

    fn prepare(self, query: &Query, config: &Config) -> Result<Vec<TransactionValue>, HttpError> {
        let mut prevouts = self.prevouts;
        let confirmed_prevouts: BTreeSet<_> = self
            .txs
            .iter()
            .filter(|(_, blockid)| blockid.is_some())
            .flat_map(|(tx, _)| tx.input.iter())
            .filter(|txin| has_prevout(txin))
            .map(|txin| txin.previous_output)
            .collect();
        prepare_txs(
            self.txs,
            |mut outpoints| {
                outpoints.retain(|outpoint| !prevouts.contains_key(outpoint));
                prevouts.extend(
                    query.chain().lookup_txos(outpoints).map_err(|err| {
                        HttpError::mempool_prevout(err, query, &confirmed_prevouts)
                    })?,
                );
                Ok(prevouts)
            },
            config,
        )
    }
}

fn prepare_history(
    query: &Query,
    config: &Config,
    mempool_history: impl FnOnce(&Mempool) -> Vec<Transaction>,
    chain_history: impl FnOnce() -> errors::Result<Vec<(Transaction, BlockId)>>,
) -> Result<Vec<TransactionValue>, HttpError> {
    // Read mempool first: a transaction confirmed between these reads remains
    // in at least one result. Prefer the confirmed entry when both contain it.
    let mut snapshot = MempoolTxs::capture(query, mempool_history);
    let chain_txs = chain_history().map_err(HttpError::lookup)?;
    let confirmed: BTreeSet<_> = chain_txs.iter().map(|(tx, _)| tx.compute_txid()).collect();
    snapshot
        .txs
        .retain(|(tx, _)| !confirmed.contains(&tx.compute_txid()));
    snapshot.txs.extend(
        chain_txs
            .into_iter()
            .map(|(tx, blockid)| (tx, Some(blockid))),
    );
    snapshot.prepare(query, config)
}

fn prepare_tx(
    hash: &Txid,
    query: &Query,
    config: &Config,
) -> Result<(TransactionValue, u32), HttpError> {
    if let Some(tx) = query
        .chain()
        .lookup_txn(hash, None)
        .map_err(HttpError::lookup)?
    {
        let blockid = query
            .chain()
            .try_tx_confirming_block(hash)
            .map_err(HttpError::lookup)?;
        let ttl = ttl_by_depth(blockid.map(|b| b.height), query);
        let tx = prepare_txs(
            vec![(tx, blockid)],
            |outpoints| {
                query
                    .chain()
                    .lookup_txos(outpoints)
                    .map_err(HttpError::lookup)
            },
            config,
        )?
        .remove(0);
        return Ok((tx, ttl));
    }

    let snapshot = MempoolTxs::capture(query, |mempool| {
        mempool.lookup_txn(hash).into_iter().collect()
    });
    prepare_captured_tx(snapshot, hash, query, config)
}

fn prepare_captured_tx(
    mut snapshot: MempoolTxs,
    hash: &Txid,
    query: &Query,
    config: &Config,
) -> Result<(TransactionValue, u32), HttpError> {
    if snapshot.txs.is_empty() {
        let tx = query
            .chain()
            .lookup_txn(hash, None)
            .map_err(HttpError::lookup)?
            .ok_or_else(|| HttpError::not_found("Transaction not found".to_string()))?;
        snapshot.txs.push((tx, None));
    }
    // Look up status after transaction selection, including the mempool path.
    let blockid = query
        .chain()
        .try_tx_confirming_block(hash)
        .map_err(HttpError::lookup)?;
    snapshot.txs[0].1 = blockid;
    let ttl = ttl_by_depth(blockid.map(|b| b.height), query);
    Ok((snapshot.prepare(query, config)?.remove(0), ttl))
}

fn prepare_txs<F>(
    txs: Vec<(Transaction, Option<BlockId>)>,
    lookup_txos: F,
    config: &Config,
) -> Result<Vec<TransactionValue>, HttpError>
where
    F: FnOnce(BTreeSet<OutPoint>) -> Result<HashMap<OutPoint, TxOut>, HttpError>,
{
    let outpoints = txs
        .iter()
        .flat_map(|(tx, _)| {
            tx.input
                .iter()
                .filter(|txin| has_prevout(txin))
                .map(|txin| txin.previous_output)
        })
        .collect();

    let prevouts = lookup_txos(outpoints)?;

    Ok(txs
        .into_iter()
        .map(|(tx, blockid)| TransactionValue::new(tx, blockid, &prevouts, config))
        .collect())
}

struct RestMetrics {
    duration: HistogramVec,
    in_flight: Gauge,
}

impl RestMetrics {
    fn new(metrics: &Metrics) -> Self {
        RestMetrics {
            duration: metrics.histogram_vec(
                HistogramOpts::new(
                    "rest_request_duration_seconds",
                    "REST server work duration including cancelled requests (seconds)",
                ),
                &["method", "route", "status"],
            ),
            in_flight: metrics.gauge(MetricOpts::new(
                "rest_requests_in_flight",
                "# of REST requests with active futures or unfinished blocking work",
            )),
        }
    }
}

/// Shared by the service future and its blocking work. Only the last owner records.
/// Duration includes body reading, queueing and work after cancellation, but excludes
/// response transmission. A synthetic 499 means no response was built (including
/// cancellation during shutdown); it is not a status sent to the client.
struct RequestState {
    metrics: Arc<RestMetrics>,
    method: &'static str,
    started: time::Instant,
    labels: Mutex<(&'static str, Option<StatusCode>)>,
}

impl RequestState {
    fn new(metrics: Arc<RestMetrics>, method: &Method) -> Arc<Self> {
        metrics.in_flight.inc();
        Arc::new(Self {
            metrics,
            method: method_label(method),
            started: time::Instant::now(),
            labels: Mutex::new((ROUTE_UNKNOWN, None)),
        })
    }

    fn set_route(&self, route: &'static str) {
        self.labels.lock().unwrap_or_else(|e| e.into_inner()).0 = route;
    }

    fn set_status(&self, status: StatusCode) {
        self.labels.lock().unwrap_or_else(|e| e.into_inner()).1 = Some(status);
    }
}

impl Drop for RequestState {
    fn drop(&mut self) {
        let (route, status) = self.labels.get_mut().unwrap_or_else(|e| e.into_inner());
        // Do not panic in Drop, including when a handler is already unwinding.
        if let Ok(histogram) = self.metrics.duration.get_metric_with_label_values(&[
            self.method,
            route,
            status.as_ref().map_or("499", StatusCode::as_str),
        ]) {
            histogram.observe(self.started.elapsed().as_secs_f64());
        }
        self.metrics.in_flight.dec();
    }
}

/// The method as a metric label. Hyper accepts arbitrary extension methods, so anything
/// non-standard collapses to "other" to keep label cardinality bounded.
fn method_label(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::PATCH => "PATCH",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "other",
    }
}

fn spawn_conn(
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    query: Arc<Query>,
    config: Arc<Config>,
    metrics: Arc<RestMetrics>,
    graceful: &GracefulShutdown,
) {
    let io = TokioIo::new(stream);
    let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
        let query = Arc::clone(&query);
        let config = Arc::clone(&config);
        let metrics = Arc::clone(&metrics);

        async move {
            let state = RequestState::new(metrics, req.method());
            let method = req.method().clone();
            let uri = req.uri().clone();

            // Read request body, enforcing a size limit and a timeout
            let body_result = tokio::time::timeout(
                REQUEST_BODY_TIMEOUT,
                Limited::new(req.into_body(), MAX_BODY_SIZE).collect(),
            )
            .await;

            let resp_result = match body_result {
                Ok(Ok(collected)) => {
                    handle_request(
                        method.clone(),
                        uri,
                        collected.to_bytes(),
                        query,
                        Arc::clone(&config),
                        Arc::clone(&state),
                    )
                    .await
                }
                // Inner Err by http_body_util::Limited, either a LengthLimitError or an error by the underlying body stream
                Ok(Err(e)) if e.is::<LengthLimitError>() => Err(HttpError(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "Request body too large".to_string(),
                )),
                Ok(Err(e)) => Err(HttpError(StatusCode::BAD_REQUEST, e.to_string())),
                // Outer Err by tokio::time::timeout()
                Err(_) => Err(HttpError(
                    StatusCode::REQUEST_TIMEOUT,
                    "Request timeout".to_string(),
                )),
            };

            let mut resp = resp_result.unwrap_or_else(|err| {
                warn!("{:?}", err);
                Response::builder()
                    .status(err.0)
                    .header("Content-Type", "text/plain")
                    .body(Full::new(Bytes::from(err.1)))
                    .unwrap()
            });
            if let Some(ref origins) = config.cors {
                resp.headers_mut()
                    .insert("Access-Control-Allow-Origin", origins.parse().unwrap());
            }
            // Set unconditionally so a reverse proxy that adds Allow-Origin itself doesn't
            // hide these from browser clients.
            #[cfg(feature = "liquid")]
            resp.headers_mut().insert(
                "Access-Control-Expose-Headers",
                "X-Asset-Registry-Status, X-Total-Results".parse().unwrap(),
            );
            state.set_status(resp.status());
            Ok::<_, hyper::Error>(resp)
        }
    });

    let conn = ServerBuilder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(REQUEST_HEADER_TIMEOUT)
        .serve_connection(io, service);
    let conn = graceful.watch(conn);
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            debug!("connection error: {}", e);
        }
    });
}

#[tokio::main]
async fn run_server(
    config: Arc<Config>,
    query: Arc<Query>,
    metrics: Arc<RestMetrics>,
    rx: oneshot::Receiver<()>,
) {
    let addr = &config.http_addr;
    let socket_file = &config.http_socket_file;

    let graceful = GracefulShutdown::new();
    let mut signal = pin!(async {
        rx.await.ok();
    });

    match socket_file {
        None => {
            let socket = create_socket(&addr);
            socket.listen(511).expect("setting backlog failed");
            socket
                .set_nonblocking(true)
                .expect("set_nonblocking failed");
            let listener =
                TcpListener::from_std(socket.into()).expect("TcpListener::from_std failed");
            info!("REST server running on {}", addr);

            loop {
                tokio::select! {
                    result = listener.accept() => {
                        match result {
                            Ok((stream, _)) => {
                                stream.set_nodelay(true).expect("failed to set TCP_NODELAY");
                                spawn_conn(stream, Arc::clone(&query), Arc::clone(&config), Arc::clone(&metrics), &graceful);
                            }
                            Err(e) => warn!("accept error: {}", e),
                        }
                    }
                    _ = &mut signal => break,
                }
            }
        }
        Some(path) => {
            if let Ok(meta) = fs::metadata(&path) {
                // Cleanup socket file left by previous execution
                if meta.file_type().is_socket() {
                    fs::remove_file(path).ok();
                }
            }

            let listener = UnixListener::bind(path).expect("UnixListener::bind failed");
            info!("REST server running on unix socket {}", path.display());

            loop {
                tokio::select! {
                    result = listener.accept() => {
                        match result {
                            Ok((stream, _)) => spawn_conn(stream, Arc::clone(&query), Arc::clone(&config), Arc::clone(&metrics), &graceful),
                            Err(e) => warn!("accept error: {}", e),
                        }
                    }
                    _ = &mut signal => break,
                }
            }
        }
    }

    // Wait for all connections to shutdown gracefully
    tokio::select! {
        _ = graceful.shutdown() => {
            debug!("all connections gracefully closed");
        }
        _ = tokio::time::sleep(time::Duration::from_secs(10)) => {
            warn!("timed out waiting for connections to close");
        }
    }
}

pub fn start(config: Arc<Config>, query: Arc<Query>, metrics: &Metrics) -> Handle {
    let (tx, rx) = oneshot::channel::<()>();
    let metrics = Arc::new(RestMetrics::new(metrics));

    Handle {
        tx,
        thread: thread::spawn(move || {
            run_server(config, query, metrics, rx);
        }),
    }
}

pub struct Handle {
    tx: oneshot::Sender<()>,
    thread: thread::JoinHandle<()>,
}

impl Handle {
    pub fn stop(self) {
        self.tx.send(()).expect("failed to send shutdown signal");
        self.thread.join().expect("REST server failed");
    }
}

/// Whether `uri` addresses the block template endpoint, one of the routes handled on the async
/// runtime rather than on the blocking pool (see `handle_request`). Matched exactly the way
/// the router below matches it, so the two cannot drift apart.
fn is_block_template_request(method: &Method, uri: &hyper::Uri) -> bool {
    let mut path = uri.path().split('/').skip(1);
    *method == Method::GET && path.next() == Some("block-template") && path.next().is_none()
}

#[cfg(feature = "liquid")]
enum AssetRegistryRoute {
    List,
    Asset(String),
    AssetSupplyDecimal(String),
}

#[cfg(feature = "liquid")]
impl AssetRegistryRoute {
    /// Matches the labels these routes had in the blocking router.
    fn label(&self) -> &'static str {
        match self {
            AssetRegistryRoute::List => "assets/registry",
            AssetRegistryRoute::Asset(_) => "asset/:asset_id",
            AssetRegistryRoute::AssetSupplyDecimal(_) => "asset/:asset_id/supply/:format?",
        }
    }
}

#[cfg(feature = "liquid")]
fn classify_asset_registry_request(
    method: &Method,
    uri: &hyper::Uri,
) -> Option<AssetRegistryRoute> {
    if *method != Method::GET {
        return None;
    }
    let path: Vec<&str> = uri.path().split('/').skip(1).collect();
    match path.as_slice() {
        ["assets", "registry"] => Some(AssetRegistryRoute::List),
        ["asset", asset] => Some(AssetRegistryRoute::Asset((*asset).to_string())),
        ["asset", asset, "supply", "decimal"] => {
            Some(AssetRegistryRoute::AssetSupplyDecimal((*asset).to_string()))
        }
        _ => None,
    }
}

/// Dispatch a request, keeping blocking work off the async worker threads.
///
/// Almost every handler is synchronous: it reads RocksDB, and some of them (transaction
/// broadcast, package submission, and any lookup in `--lightmode`) make a blocking JSON-RPC
/// call to the daemon. Running those directly on a Tokio worker lets a slow or unresponsive
/// daemon park every worker the runtime has, at which point even fully in-memory endpoints
/// such as `GET /blocks/tip/height` stop being served. Moving them to the blocking pool
/// keeps the runtime free to answer everything else.
///
/// The block template and v2 asset registry endpoints are the exceptions: they are genuinely
/// asynchronous and already move or avoid blocking work, so they stay on the runtime.
///
/// Shares request accounting with the worker so cancellation cannot hide its work.
#[trace]
async fn handle_request(
    method: Method,
    uri: hyper::Uri,
    body: Bytes,
    query: Arc<Query>,
    config: Arc<Config>,
    state: Arc<RequestState>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    if is_block_template_request(&method, &uri) {
        state.set_route("block-template");
        return handle_block_template_request(&query, &config).await;
    }

    #[cfg(feature = "liquid")]
    if let Some(route) = classify_asset_registry_request(&method, &uri) {
        state.set_route(route.label());
        return handle_asset_registry_request(route, &uri, Arc::clone(&query)).await;
    }

    let path = uri.path().to_string();
    tokio::task::spawn_blocking(move || {
        handle_blocking_request(method, uri, body, &query, &config, &state)
    })
    .await
    .unwrap_or_else(|err| Err(HttpError::blocking_task_failed(&path, err)))
}

async fn handle_block_template_request(
    query: &Query,
    config: &Config,
) -> Result<Response<Full<Bytes>>, HttpError> {
    if !config.enable_mining_rest {
        return Err(HttpError::forbidden(
            "mining REST endpoints are disabled".to_string(),
        ));
    }
    getblocktemplate_response(query.getblocktemplate().await)
}

#[cfg(feature = "liquid")]
async fn handle_asset_registry_request(
    route: AssetRegistryRoute,
    uri: &hyper::Uri,
    query: Arc<Query>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    match route {
        AssetRegistryRoute::List => handle_assets_registry(uri, query).await,
        AssetRegistryRoute::Asset(asset_str) => handle_asset(&asset_str, query).await,
        AssetRegistryRoute::AssetSupplyDecimal(asset_str) => {
            handle_asset_supply_decimal(&asset_str, query).await
        }
    }
}

#[cfg(feature = "liquid")]
async fn handle_assets_registry(
    uri: &hyper::Uri,
    query: Arc<Query>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    let query_pairs = match uri.query() {
        Some(value) => form_urlencoded::parse(value.as_bytes())
            .into_owned()
            .collect::<Vec<(String, String)>>(),
        None => vec![],
    };
    let query_params = query_pairs.iter().cloned().collect::<HashMap<_, _>>();

    let start_index: usize = query_params
        .get("start_index")
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let limit: usize = query_params
        .get("limit")
        .and_then(|n| n.parse().ok())
        .map(|n: usize| n.min(ASSETS_MAX_PER_PAGE))
        .unwrap_or(ASSETS_PER_PAGE);
    let sorting = AssetSorting::from_query_params(&query_params)?;
    let filters = AssetSearchFilters::from_query_pairs(&query_pairs)?;
    let (total_num, assets) = match query
        .list_registry_assets(start_index, limit, sorting, filters)
        .await
    {
        Ok(page) => page,
        // The registry answered; this server is still indexing a recent issuance or syncing.
        Err(error @ RegistryError::LocalIndexBehind(_)) => {
            let HttpError(status, body) = HttpError::from_registry_error(error);
            return Ok(Response::builder()
                .status(status)
                .header("Content-Type", "text/plain")
                .header("Cache-Control", "no-store")
                .header("Retry-After", LOCAL_INDEX_RETRY_AFTER_SECS.to_string())
                .body(Full::new(Bytes::from(body)))
                .unwrap());
        }
        Err(error) => return Err(HttpError::from_registry_error(error)),
    };

    Ok(Response::builder()
        // Disable caching because we don't currently support caching with query string params
        .header("Cache-Control", "no-store")
        .header("Content-Type", "application/json")
        .header("X-Total-Results", total_num.to_string())
        .body(Full::new(Bytes::from(serde_json::to_string(&assets)?)))
        .unwrap())
}

#[cfg(feature = "liquid")]
async fn lookup_asset_with_registry(
    asset_id: AssetId,
    query: Arc<Query>,
) -> Result<AssetLookup, HttpError> {
    let local_query = Arc::clone(&query);
    let asset = tokio::task::spawn_blocking(move || local_query.lookup_asset_local(&asset_id))
        .await
        .map_err(|err| HttpError::blocking_task_failed(&format!("/asset/{}", asset_id), err))?
        .map_err(HttpError::lookup)?
        .ok_or_else(|| HttpError::not_found("Asset id not found".to_string()))?;
    Ok(query.attach_registry_metadata(&asset_id, asset).await)
}

/// The registry status is also in the body because clients that ignore headers would
/// otherwise read an asset whose metadata is unavailable as unregistered.
#[cfg(feature = "liquid")]
#[derive(Serialize)]
struct AssetResponse {
    #[serde(flatten)]
    asset: LiquidAsset,
    #[serde(skip_serializing_if = "Option::is_none")]
    registry_status: Option<&'static str>,
}

#[cfg(feature = "liquid")]
async fn handle_asset(
    asset_str: &str,
    query: Arc<Query>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    let asset_id = AssetId::from_str(asset_str)?;
    let lookup = lookup_asset_with_registry(asset_id, query).await?;
    let body = AssetResponse {
        asset: lookup.asset,
        registry_status: lookup.registry_status.label(),
    };
    let response = match lookup.registry_status {
        AssetRegistryStatus::Stale | AssetRegistryStatus::Unavailable(_) => {
            json_response_no_store(body, StatusCode::OK)
        }
        AssetRegistryStatus::NotRequested
        | AssetRegistryStatus::Available
        | AssetRegistryStatus::NotFound => json_response(body, TTL_SHORT),
    }?;
    Ok(with_registry_status_header(
        response,
        &lookup.registry_status,
    ))
}

#[cfg(feature = "liquid")]
async fn handle_asset_supply_decimal(
    asset_str: &str,
    query: Arc<Query>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    let asset_id = AssetId::from_str(asset_str)?;
    let lookup = lookup_asset_with_registry(asset_id, query).await?;
    let cacheable = match &lookup.registry_status {
        // Precision comes only from the registry; formatting without it would misreport
        // the supply by up to 10^precision.
        AssetRegistryStatus::Unavailable(error) => {
            return Err(HttpError::from_registry_error(error.clone()))
        }
        AssetRegistryStatus::Stale => false,
        AssetRegistryStatus::NotRequested
        | AssetRegistryStatus::Available
        | AssetRegistryStatus::NotFound => true,
    };
    let supply = lookup
        .asset
        .supply()
        .ok_or_else(|| HttpError::from("Asset supply is blinded".to_string()))?;
    let precision = lookup.asset.precision();
    let body = if precision > 0 {
        format_decimal_amount(supply, precision)
    } else {
        supply.to_string()
    };

    let mut response = http_message(StatusCode::OK, body, TTL_SHORT)?;
    if !cacheable {
        response
            .headers_mut()
            .insert("Cache-Control", "no-store".parse().unwrap());
    }
    Ok(with_registry_status_header(
        response,
        &lookup.registry_status,
    ))
}

#[cfg(feature = "liquid")]
fn with_registry_status_header(
    mut response: Response<Full<Bytes>>,
    status: &AssetRegistryStatus,
) -> Response<Full<Bytes>> {
    if let Some(label) = status.label() {
        response
            .headers_mut()
            .insert("X-Asset-Registry-Status", label.parse().unwrap());
    }
    response
}

/// The synchronous body of the router. Always invoked from the blocking pool by
/// `handle_request`, never directly from an async worker thread.
///
/// Each arm sets `route` to its route template before doing any work, so the metrics label
/// is right even when the handler returns early with an error. Templates never contain path
/// parameters, which keeps addresses, txids and hashes out of the metric labels.
#[trace]
fn handle_blocking_request(
    method: Method,
    uri: hyper::Uri,
    body: Bytes,
    query: &Query,
    config: &Config,
    state: &RequestState,
) -> Result<Response<Full<Bytes>>, HttpError> {
    // TODO it looks hyper does not have routing and query parsing :(
    let path: Vec<&str> = uri.path().split('/').skip(1).collect();
    let query_params = match uri.query() {
        Some(value) => form_urlencoded::parse(&value.as_bytes())
            .into_owned()
            .collect::<HashMap<String, String>>(),
        None => HashMap::new(),
    };

    debug!("handle {:?} {:?}", method, uri);
    match (
        &method,
        path.get(0),
        path.get(1),
        path.get(2),
        path.get(3),
        path.get(4),
    ) {
        (&Method::GET, Some(&"blocks"), Some(&"tip"), Some(&"hash"), None, None) => {
            state.set_route("blocks/tip/hash");
            http_message(
                StatusCode::OK,
                query.chain().best_hash().to_string(),
                TTL_SHORT,
            )
        }

        (&Method::GET, Some(&"blocks"), Some(&"tip"), Some(&"height"), None, None) => {
            state.set_route("blocks/tip/height");
            http_message(
                StatusCode::OK,
                query.chain().best_height().to_string(),
                TTL_SHORT,
            )
        }

        (&Method::GET, Some(&"blocks"), start_height, None, None, None) => {
            state.set_route("blocks/:start_height?");
            let start_height = start_height.and_then(|height| height.parse::<usize>().ok());
            blocks(&query, start_height)
        }
        (&Method::GET, Some(&"block-height"), Some(height), None, None, None) => {
            state.set_route("block-height/:height");
            let height = height.parse::<usize>()?;
            let header = query
                .chain()
                .header_by_height(height)
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;
            let ttl = ttl_by_depth(Some(height), query);
            http_message(StatusCode::OK, header.hash().to_string(), ttl)
        }
        (&Method::GET, Some(&"block"), Some(hash), None, None, None) => {
            state.set_route("block/:hash");
            let hash = BlockHash::from_str(hash)?;
            let blockhm = query
                .chain()
                .get_block_with_meta(&hash)
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;
            let block_value = BlockValue::new(blockhm);
            json_response(block_value, TTL_LONG)
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"status"), None, None) => {
            state.set_route("block/:hash/status");
            let hash = BlockHash::from_str(hash)?;
            let status = query.chain().get_block_status(&hash);
            let ttl = ttl_by_depth(status.height, query);
            json_response(status, ttl)
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"txids"), None, None) => {
            state.set_route("block/:hash/txids");
            let hash = BlockHash::from_str(hash)?;
            let txids = query
                .chain()
                .try_get_block_txids(&hash)
                .map_err(HttpError::lookup)?
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;
            json_response(txids, TTL_LONG)
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"header"), None, None) => {
            state.set_route("block/:hash/header");
            let hash = BlockHash::from_str(hash)?;
            let header = query
                .chain()
                .get_block_header(&hash)
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;

            let header_hex = encode::serialize_hex(&header);
            http_message(StatusCode::OK, header_hex, TTL_LONG)
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"raw"), None, None) => {
            state.set_route("block/:hash/raw");
            let hash = BlockHash::from_str(hash)?;
            let raw = query
                .chain()
                .get_block_raw(&hash)
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;

            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/octet-stream")
                .header("Cache-Control", format!("public, max-age={:}", TTL_LONG))
                .body(Full::new(Bytes::from(raw)))
                .unwrap())
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"txid"), Some(index), None) => {
            state.set_route("block/:hash/txid/:index");
            let hash = BlockHash::from_str(hash)?;
            let index: usize = index.parse()?;
            let txids = query
                .chain()
                .try_get_block_txids(&hash)
                .map_err(HttpError::lookup)?
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;
            if index >= txids.len() {
                bail!(HttpError::not_found("tx index out of range".to_string()));
            }
            http_message(StatusCode::OK, txids[index].to_string(), TTL_LONG)
        }
        (&Method::GET, Some(&"block"), Some(hash), Some(&"txs"), start_index, None) => {
            state.set_route("block/:hash/txs/:start_index?");
            let hash = BlockHash::from_str(hash)?;

            // Add lightweight validation that block exists before fetching transactions,
            // to avoid expensive lookups in case of invalid block hash
            query
                .chain()
                .get_block_header(&hash)
                .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;

            let start_index = start_index
                .map_or(0u32, |el| el.parse().unwrap_or(0))
                .max(0u32) as usize;

            ensure!(
                start_index % CHAIN_TXS_PER_PAGE == 0,
                "start index must be a multiple of {}",
                CHAIN_TXS_PER_PAGE
            );

            // The BlockId would not be available for stale blocks
            let blockid = query.chain().blockid_by_hash(&hash);

            let txs = query
                .chain()
                .get_block_txs(&hash, start_index, CHAIN_TXS_PER_PAGE)
                .map_err(HttpError::block_txs)?
                .into_iter()
                .map(|tx| (tx, blockid))
                .collect();

            // XXX stale blocks alway get TTL_SHORT
            let ttl = ttl_by_depth(blockid.map(|b| b.height), query);

            json_response(
                prepare_txs(
                    txs,
                    |outpoints| {
                        query
                            .chain()
                            .lookup_txos(outpoints)
                            .map_err(HttpError::lookup)
                    },
                    config,
                )?,
                ttl,
            )
        }

        // Batch Address call to avoid spamming with multiple address GET calls
        (&Method::POST, Some(script_type @ &"address"), None, None, None, None)
		| (&Method::POST, Some(script_type @ &"scripthash"), None, None, None, None) => {
            #[derive(Serialize, Deserialize)]
            struct Address {
                address: String,
                chain_stats: crate::new_index::schema::ScriptStats,
                mempool_stats: crate::new_index::schema::ScriptStats
            }

            let mut v :Vec<Address> = Vec::new();

            let s = String::from_utf8(body.to_vec())?;

            for address in s.split(","){
            	let script_hash = to_scripthash(script_type, address, config.network_type)?;
            	let stats = query.stats(&script_hash[..]);
                let address_obj = Address {
                    address: String::from(address),
                    chain_stats: stats.0,
                    mempool_stats: stats.1
                };
                v.push(address_obj)
   			}
            
            json_response(
                json!(v),
                TTL_SHORT,
            )
		}

        (&Method::GET, Some(script_type @ &"address"), Some(script_str), None, None, None)
        | (&Method::GET, Some(script_type @ &"scripthash"), Some(script_str), None, None, None) => {
            state.set_route(script_route(
                script_type,
                "address/:address",
                "scripthash/:scripthash",
            ));
            let script_hash = to_scripthash(script_type, script_str, config.network_type)?;
            let stats = query.stats(&script_hash[..])?;
            json_response(
                json!({
                    *script_type: script_str,
                    "chain_stats": stats.0,
                    "mempool_stats": stats.1,
                }),
                TTL_SHORT,
            )
        }
        (
            &Method::GET,
            Some(script_type @ &"address"),
            Some(script_str),
            Some(&"txs"),
            None,
            None,
        )
        | (
            &Method::GET,
            Some(script_type @ &"scripthash"),
            Some(script_str),
            Some(&"txs"),
            None,
            None,
        ) => {
            state.set_route(script_route(
                script_type,
                "address/:address/txs",
                "scripthash/:scripthash/txs",
            ));
            let script_hash = to_scripthash(script_type, script_str, config.network_type)?;
            let txs = prepare_history(
                query,
                config,
                |mempool| mempool.history(&script_hash[..], MAX_MEMPOOL_TXS),
                || {
                    query
                        .chain()
                        .history(&script_hash[..], None, CHAIN_TXS_PER_PAGE)
                },
            )?;

            json_response(txs, TTL_SHORT)
        }

        (
            &Method::GET,
            Some(script_type @ &"address"),
            Some(script_str),
            Some(&"txs"),
            Some(&"chain"),
            last_seen_txid,
        )
        | (
            &Method::GET,
            Some(script_type @ &"scripthash"),
            Some(script_str),
            Some(&"txs"),
            Some(&"chain"),
            last_seen_txid,
        ) => {
            state.set_route(script_route(
                script_type,
                "address/:address/txs/chain/:last_seen_txid?",
                "scripthash/:scripthash/txs/chain/:last_seen_txid?",
            ));
            let script_hash = to_scripthash(script_type, script_str, config.network_type)?;
            let last_seen_txid = last_seen_txid.and_then(|txid| Txid::from_str(txid).ok());
            let txs = query
                .chain()
                .history(
                    &script_hash[..],
                    last_seen_txid.as_ref(),
                    CHAIN_TXS_PER_PAGE,
                )
                .map_err(HttpError::lookup)?
                .into_iter()
                .map(|(tx, blockid)| (tx, Some(blockid)))
                .collect();

            json_response(
                prepare_txs(
                    txs,
                    |outpoints| {
                        query
                            .chain()
                            .lookup_txos(outpoints)
                            .map_err(HttpError::lookup)
                    },
                    config,
                )?,
                TTL_SHORT,
            )
        }
        (
            &Method::GET,
            Some(script_type @ &"address"),
            Some(script_str),
            Some(&"txs"),
            Some(&"mempool"),
            None,
        )
        | (
            &Method::GET,
            Some(script_type @ &"scripthash"),
            Some(script_str),
            Some(&"txs"),
            Some(&"mempool"),
            None,
        ) => {
            state.set_route(script_route(
                script_type,
                "address/:address/txs/mempool",
                "scripthash/:scripthash/txs/mempool",
            ));
            let script_hash = to_scripthash(script_type, script_str, config.network_type)?;
            let txs = MempoolTxs::capture(query, |mempool| {
                mempool.history(&script_hash[..], MAX_MEMPOOL_TXS)
            })
            .prepare(query, config)?;

            json_response(txs, TTL_SHORT)
        }

        (
            &Method::GET,
            Some(script_type @ &"address"),
            Some(script_str),
            Some(&"utxo"),
            None,
            None,
        )
        | (
            &Method::GET,
            Some(script_type @ &"scripthash"),
            Some(script_str),
            Some(&"utxo"),
            None,
            None,
        ) => {
            state.set_route(script_route(
                script_type,
                "address/:address/utxo",
                "scripthash/:scripthash/utxo",
            ));
            let script_hash = to_scripthash(script_type, script_str, config.network_type)?;
            let utxos: Vec<UtxoValue> = query
                .utxo(&script_hash[..])?
                .into_iter()
                .map(UtxoValue::from)
                .collect();
            // XXX paging?
            json_response(utxos, TTL_SHORT)
        }
        (&Method::GET, Some(&"address-prefix"), Some(prefix), None, None, None) => {
            state.set_route("address-prefix/:prefix");
            if !config.address_search {
                return Err(HttpError::from("address search disabled".to_string()));
            }
            let results = query.chain().address_search(prefix, ADDRESS_SEARCH_LIMIT);
            json_response(results, TTL_SHORT)
        }
        (&Method::GET, Some(&"tx"), Some(hash), None, None, None) => {
            state.set_route("tx/:txid");
            let hash = Txid::from_str(hash)?;
            let (tx, ttl) = prepare_tx(&hash, query, config)?;

            json_response(tx, ttl)
        }
        (&Method::GET, Some(&"tx"), Some(hash), Some(out_type @ &"hex"), None, None)
        | (&Method::GET, Some(&"tx"), Some(hash), Some(out_type @ &"raw"), None, None) => {
            state.set_route(match *out_type {
                "raw" => "tx/:txid/raw",
                _ => "tx/:txid/hex",
            });
            let hash = Txid::from_str(hash)?;
            let rawtx = query
                .lookup_raw_txn(&hash)
                .ok_or_else(|| HttpError::not_found("Transaction not found".to_string()))?;

            let (content_type, body) = match *out_type {
                "raw" => ("application/octet-stream", Bytes::from(rawtx)),
                "hex" => ("text/plain", Bytes::from(rawtx.to_lower_hex_string())),
                _ => unreachable!(),
            };
            let ttl = ttl_by_depth(query.get_tx_status(&hash).block_height, query);

            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", content_type)
                .header("Cache-Control", format!("public, max-age={:}", ttl))
                .body(Full::new(body))
                .unwrap())
        }
        (&Method::GET, Some(&"tx"), Some(hash), Some(&"status"), None, None) => {
            state.set_route("tx/:txid/status");
            let hash = Txid::from_str(hash)?;
            let status = query.get_tx_status(&hash);
            let ttl = ttl_by_depth(status.block_height, query);
            json_response(status, ttl)
        }

        (&Method::GET, Some(&"tx"), Some(hash), Some(&"merkle-proof"), None, None) => {
            state.set_route("tx/:txid/merkle-proof");
            let hash = Txid::from_str(hash)?;
            let blockid = query.chain().tx_confirming_block(&hash).ok_or_else(|| {
                HttpError::not_found("Transaction not found or is unconfirmed".to_string())
            })?;
            let (merkle, pos) =
                electrum_merkle::get_tx_merkle_proof(query.chain(), &hash, &blockid.hash)?;
            let merkle: Vec<String> = merkle.into_iter().map(|txid| txid.to_string()).collect();
            let ttl = ttl_by_depth(Some(blockid.height), query);
            json_response(
                json!({ "block_height": blockid.height, "merkle": merkle, "pos": pos }),
                ttl,
            )
        }
        #[cfg(not(feature = "liquid"))]
        (&Method::GET, Some(&"tx"), Some(hash), Some(&"merkleblock-proof"), None, None) => {
            state.set_route("tx/:txid/merkleblock-proof");
            let hash = Txid::from_str(hash)?;

            let merkleblock = query.chain().get_merkleblock_proof(&hash).ok_or_else(|| {
                HttpError::not_found("Transaction not found or is unconfirmed".to_string())
            })?;

            let height = query
                .chain()
                .height_by_hash(&merkleblock.header.block_hash());

            http_message(
                StatusCode::OK,
                encode::serialize_hex(&merkleblock),
                ttl_by_depth(height, query),
            )
        }
        (&Method::GET, Some(&"tx"), Some(hash), Some(&"outspend"), Some(index), None) => {
            state.set_route("tx/:txid/outspend/:vout");
            let hash = Txid::from_str(hash)?;
            let outpoint = OutPoint {
                txid: hash,
                vout: index.parse::<u32>()?,
            };
            let spend = query
                .lookup_spend(&outpoint)
                .map_or_else(SpendingValue::default, SpendingValue::from);
            let ttl = ttl_by_depth(
                spend
                    .status
                    .as_ref()
                    .and_then(|ref status| status.block_height),
                query,
            );
            json_response(spend, ttl)
        }
        (&Method::GET, Some(&"tx"), Some(hash), Some(&"outspends"), None, None) => {
            state.set_route("tx/:txid/outspends");
            let hash = Txid::from_str(hash)?;
            let tx = query
                .lookup_txn(&hash)
                .map_err(HttpError::lookup)?
                .ok_or_else(|| HttpError::not_found("Transaction not found".to_string()))?;
            let spends: Vec<SpendingValue> = query
                .lookup_tx_spends(&tx)
                .into_iter()
                .map(|spend| spend.map_or_else(SpendingValue::default, SpendingValue::from))
                .collect();
            // @TODO long ttl if all outputs are either spent long ago or unspendable
            json_response(spends, TTL_SHORT)
        }
        (&Method::GET, Some(&"broadcast"), None, None, None, None)
        | (&Method::POST, Some(&"tx"), None, None, None, None) => {
            state.set_route(match method {
                Method::POST => "tx",
                _ => "broadcast",
            });
            // accept both POST and GET for backward compatibility.
            // GET will eventually be removed in favor of POST.
            let txhex = match method {
                Method::POST => String::from_utf8(body.to_vec())?,
                Method::GET => query_params
                    .get("tx")
                    .cloned()
                    .ok_or_else(|| HttpError::from("Missing tx".to_string()))?,
                _ => return http_message(StatusCode::METHOD_NOT_ALLOWED, "Invalid method", 0),
            };
            let txid = query.broadcast_raw(&txhex)?;
            http_message(StatusCode::OK, txid.to_string(), 0)
        }
        (&Method::POST, Some(&"txs"), Some(&"package"), None, None, None) => {
            state.set_route("txs/package");
            let txhexes: Vec<String> =
                serde_json::from_str(String::from_utf8(body.to_vec())?.as_str())?;

            // Query::submit_package() enforces this too; checking here first keeps the
            // descriptive message (its error is mapped to a generic description below) and
            // skips the per-item pre-checks for oversized packages.
            if txhexes.len() > MAX_PACKAGE_TXS {
                Result::Err(HttpError::from(format!(
                    "Exceeded maximum of {} transactions",
                    MAX_PACKAGE_TXS
                )))?
            }

            let maxfeerate = query_params
                .get("maxfeerate")
                .map(|s| {
                    s.parse::<f64>()
                        .map_err(|_| HttpError::from("Invalid maxfeerate".to_string()))
                })
                .transpose()?;

            let maxburnamount = query_params
                .get("maxburnamount")
                .map(|s| {
                    s.parse::<f64>()
                        .map_err(|_| HttpError::from("Invalid maxburnamount".to_string()))
                })
                .transpose()?;

            // pre-checks
            txhexes.iter().enumerate().try_for_each(|(index, txhex)| {
                // each transaction must be of reasonable size
                // (more than 60 bytes, within 400kWU standardness limit)
                if !(120..800_000).contains(&txhex.len()) {
                    Result::Err(HttpError::from(format!(
                        "Invalid transaction size for item {}",
                        index
                    )))
                } else {
                    // must be a valid hex string
                    HexToBytesIter::new(txhex)
                        .map_err(|_| {
                            HttpError::from(format!("Invalid transaction hex for item {}", index))
                        })?
                        .filter(|r| r.is_err())
                        .next()
                        .transpose()
                        .map_err(|_| {
                            HttpError::from(format!("Invalid transaction hex for item {}", index))
                        })
                        .map(|_| ())
                }
            })?;

            let result = query
                .submit_package(txhexes, maxfeerate, maxburnamount)
                .map_err(|err| HttpError::from(err.description().to_string()))?;

            json_response(result, TTL_SHORT)
        }

        (&Method::GET, Some(&"mempool"), None, None, None, None) => {
            state.set_route("mempool");
            json_response(query.mempool().backlog_stats(), TTL_SHORT)
        }
        (&Method::GET, Some(&"mempool"), Some(&"txids"), None, None, None) => {
            state.set_route("mempool/txids");
            json_response(query.mempool().txids(), TTL_SHORT)
        }
        (&Method::GET, Some(&"mempool"), Some(&"recent"), None, None, None) => {
            state.set_route("mempool/recent");
            let mempool = query.mempool();
            let recent = mempool.recent_txs_overview();
            json_response(recent, TTL_MEMPOOL_RECENT)
        }

        (&Method::GET, Some(&"fee-estimates"), None, None, None, None) => {
            state.set_route("fee-estimates");
            json_response(query.estimate_fee_map(), TTL_SHORT)
        }

        // NOTE: asynchronous endpoints are intercepted by `handle_request` before reaching
        // this synchronous router. See the route classifiers above.
        #[cfg(feature = "liquid")]
        (&Method::GET, Some(&"asset"), Some(asset_str), Some(&"txs"), None, None) => {
            state.set_route("asset/:asset_id/txs");
            let asset_id = AssetId::from_str(asset_str)?;
            let txs = prepare_history(
                query,
                config,
                |mempool| mempool.asset_history(&asset_id, MAX_MEMPOOL_TXS),
                || {
                    query
                        .chain()
                        .asset_history(&asset_id, None, CHAIN_TXS_PER_PAGE)
                },
            )?;

            json_response(txs, TTL_SHORT)
        }

        #[cfg(feature = "liquid")]
        (
            &Method::GET,
            Some(&"asset"),
            Some(asset_str),
            Some(&"txs"),
            Some(&"chain"),
            last_seen_txid,
        ) => {
            state.set_route("asset/:asset_id/txs/chain/:last_seen_txid?");
            let asset_id = AssetId::from_str(asset_str)?;
            let last_seen_txid = last_seen_txid.and_then(|txid| Txid::from_str(txid).ok());
            let txs = query
                .chain()
                .asset_history(&asset_id, last_seen_txid.as_ref(), CHAIN_TXS_PER_PAGE)
                .map_err(HttpError::lookup)?
                .into_iter()
                .map(|(tx, blockid)| (tx, Some(blockid)))
                .collect();

            json_response(
                prepare_txs(
                    txs,
                    |outpoints| {
                        query
                            .chain()
                            .lookup_txos(outpoints)
                            .map_err(HttpError::lookup)
                    },
                    config,
                )?,
                TTL_SHORT,
            )
        }

        #[cfg(feature = "liquid")]
        (&Method::GET, Some(&"asset"), Some(asset_str), Some(&"txs"), Some(&"mempool"), None) => {
            state.set_route("asset/:asset_id/txs/mempool");
            let asset_id = AssetId::from_str(asset_str)?;
            let txs = MempoolTxs::capture(query, |mempool| {
                mempool.asset_history(&asset_id, MAX_MEMPOOL_TXS)
            })
            .prepare(query, config)?;

            json_response(txs, TTL_SHORT)
        }

        #[cfg(feature = "liquid")]
        (&Method::GET, Some(&"asset"), Some(asset_str), Some(&"supply"), None, None) => {
            state.set_route("asset/:asset_id/supply/:format?");
            let asset_id = AssetId::from_str(asset_str)?;
            let asset_entry = query
                .lookup_asset_local(&asset_id)
                .map_err(HttpError::lookup)?
                .ok_or_else(|| HttpError::not_found("Asset id not found".to_string()))?;
            let supply = asset_entry
                .supply()
                .ok_or_else(|| HttpError::from("Asset supply is blinded".to_string()))?;
            http_message(StatusCode::OK, supply.to_string(), TTL_SHORT)
        }

        _ => Err(HttpError::not_found(format!(
            "endpoint does not exist {:?}",
            uri.path()
        ))),
    }
}

/// The route template of an arm shared by the `address` and `scripthash` endpoints.
fn script_route(
    script_type: &str,
    address: &'static str,
    scripthash: &'static str,
) -> &'static str {
    if script_type == "address" {
        address
    } else {
        scripthash
    }
}

fn http_message<T>(
    status: StatusCode,
    message: T,
    ttl: u32,
) -> Result<Response<Full<Bytes>>, HttpError>
where
    T: Into<Bytes>,
{
    Ok(Response::builder()
        .status(status)
        .header("Content-Type", "text/plain")
        .header("Cache-Control", format!("public, max-age={:}", ttl))
        .body(Full::new(message.into()))
        .unwrap())
}

#[cfg(feature = "liquid")]
fn format_decimal_amount(amount: u64, precision: u8) -> String {
    if precision == 0 {
        return amount.to_string();
    }

    let precision = usize::from(precision);
    let digits = amount.to_string();
    let (whole, fractional) = if digits.len() > precision {
        let split = digits.len() - precision;
        (digits[..split].to_string(), digits[split..].to_string())
    } else {
        (
            "0".to_string(),
            format!("{}{}", "0".repeat(precision - digits.len()), digits),
        )
    };
    let fractional = fractional.trim_end_matches('0');
    if fractional.is_empty() {
        whole
    } else {
        format!("{}.{}", whole, fractional)
    }
}

fn json_response<T: Serialize>(value: T, ttl: u32) -> Result<Response<Full<Bytes>>, HttpError> {
    json_response_with_status(value, StatusCode::OK, ttl)
}

fn json_response_with_status<T: Serialize>(
    value: T,
    status: StatusCode,
    ttl: u32,
) -> Result<Response<Full<Bytes>>, HttpError> {
    let value = serde_json::to_string(&value)?;
    Ok(Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .header("Cache-Control", format!("public, max-age={:}", ttl))
        .body(Full::new(Bytes::from(value)))
        .unwrap())
}

fn json_response_no_store<T: Serialize>(
    value: T,
    status: StatusCode,
) -> Result<Response<Full<Bytes>>, HttpError> {
    let value = serde_json::to_string(&value)?;
    Ok(Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .header("Cache-Control", "no-store")
        .body(Full::new(Bytes::from(value)))
        .unwrap())
}

fn json_bytes_response_no_store(body: Bytes) -> Result<Response<Full<Bytes>>, HttpError> {
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/json")
        .header("Cache-Control", "no-store")
        .body(Full::new(body))
        .unwrap())
}

fn text_response_no_store<T: Into<Bytes>>(
    status: StatusCode,
    message: T,
) -> Result<Response<Full<Bytes>>, HttpError> {
    Ok(Response::builder()
        .status(status)
        .header("Content-Type", "text/plain")
        .header("Cache-Control", "no-store")
        .body(Full::new(message.into()))
        .unwrap())
}

fn getblocktemplate_response(
    result: errors::Result<Bytes>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    match result {
        Ok(body) => json_bytes_response_no_store(body),
        Err(err) => {
            if let Some((code, message)) = getblocktemplate_rpc_error(&err) {
                return json_response_no_store(
                    json!({ "error": { "code": code, "message": message } }),
                    StatusCode::BAD_GATEWAY,
                );
            }
            if let errors::ErrorKind::Connection(message) = err.kind() {
                return text_response_no_store(StatusCode::BAD_GATEWAY, message.clone());
            }
            text_response_no_store(StatusCode::BAD_GATEWAY, err.to_string())
        }
    }
}

fn getblocktemplate_rpc_error(err: &errors::Error) -> Option<(i64, String)> {
    match err.kind() {
        errors::ErrorKind::RpcError(code, message, method)
            if method == "getblocktemplate" || method == "getnewblockhex" =>
        {
            Some((*code, message.clone()))
        }
        _ => None,
    }
}

#[trace]
fn blocks(query: &Query, start_height: Option<usize>) -> Result<Response<Full<Bytes>>, HttpError> {
    let mut values = Vec::new();
    let mut current_hash = match start_height {
        Some(height) => *query
            .chain()
            .header_by_height(height)
            .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?
            .hash(),
        None => query.chain().best_hash(),
    };

    let zero = [0u8; 32];
    for _ in 0..BLOCK_LIMIT {
        let blockhm = query
            .chain()
            .get_block_with_meta(&current_hash)
            .ok_or_else(|| HttpError::not_found("Block not found".to_string()))?;
        current_hash = blockhm.header_entry.header().prev_blockhash;

        #[allow(unused_mut)]
        let mut value = BlockValue::new(blockhm);

        #[cfg(feature = "liquid")]
        {
            // exclude ExtData in block list view
            value.ext = None;
        }
        values.push(value);

        if current_hash[..] == zero[..] {
            break;
        }
    }
    json_response(values, TTL_SHORT)
}

fn to_scripthash(
    script_type: &str,
    script_str: &str,
    network: Network,
) -> Result<FullHash, HttpError> {
    match script_type {
        "address" => address_to_scripthash(script_str, network),
        "scripthash" => parse_scripthash(script_str),
        _ => bail!("Invalid script type".to_string()),
    }
}

fn address_to_scripthash(addr: &str, network: Network) -> Result<FullHash, HttpError> {
    #[cfg(not(feature = "liquid"))]
    let addr = address::Address::from_str(addr)?;
    #[cfg(feature = "liquid")]
    let addr = address::Address::parse_with_params(addr, network.address_params())?;

    #[cfg(not(feature = "liquid"))]
    let is_expected_net = addr.is_valid_for_network(network.into());

    #[cfg(feature = "liquid")]
    let is_expected_net = addr.params == network.address_params();

    if !is_expected_net {
        bail!(HttpError::from("Address on invalid network".to_string()))
    }

    #[cfg(not(feature = "liquid"))]
    let addr = addr.assume_checked();

    Ok(compute_script_hash(&addr.script_pubkey()))
}

fn parse_scripthash(scripthash: &str) -> Result<FullHash, HttpError> {
    FullHash::from_hex(scripthash).map_err(|_| HttpError::from("Invalid scripthash".to_string()))
}

#[derive(Debug)]
struct HttpError(StatusCode, String);

impl HttpError {
    fn not_found(msg: String) -> Self {
        HttpError(StatusCode::NOT_FOUND, msg)
    }

    fn forbidden(msg: String) -> Self {
        HttpError(StatusCode::FORBIDDEN, msg)
    }

    fn lookup(err: errors::Error) -> Self {
        // A history that exceeds the configured scan limit is a property of the
        // requested scripthash, not a transient server-side failure.
        if let errors::ErrorKind::TooBigHistory = err.kind() {
            return HttpError::from(err.to_string());
        }
        let status = StatusCode::SERVICE_UNAVAILABLE;
        warn!("REST lookup failed status='{}' err='{:?}'", status, err);
        HttpError(status, err.to_string())
    }

    /// The handler panicked or was cancelled; hyper still needs a response.
    fn blocking_task_failed(path: &str, err: tokio::task::JoinError) -> Self {
        warn!("request handler for path='{}' failed: {}", path, err);
        HttpError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal server error".to_string(),
        )
    }

    fn block_txs(err: errors::Error) -> Self {
        match err.kind() {
            errors::ErrorKind::InvalidParams(_) => HttpError::from(err.to_string()),
            _ => HttpError::lookup(err),
        }
    }

    fn mempool_prevout(
        err: errors::Error,
        query: &Query,
        confirmed_prevouts: &BTreeSet<OutPoint>,
    ) -> Self {
        if let errors::ErrorKind::MissingTxo(missing) = err.kind() {
            let used_by_confirmed_tx = confirmed_prevouts
                .iter()
                .any(|outpoint| outpoint.to_string() == *missing);
            let confirmed_parent =
                missing_txo_txid(missing).map(|txid| query.chain().try_tx_confirming_block(&txid));
            let confirmed_parent = match confirmed_parent {
                Some(Ok(blockid)) => blockid.is_some(),
                Some(Err(err)) => return HttpError::lookup(err),
                None => false,
            };
            if !used_by_confirmed_tx && !confirmed_parent {
                warn!("REST mempool prevout vanished err='{:?}'", err);
                return HttpError::not_found(err.to_string());
            }
        }
        HttpError::lookup(err)
    }

    #[cfg(feature = "liquid")]
    fn from_registry_error(error: RegistryError) -> Self {
        let status = match &error {
            RegistryError::InvalidRequest(_) => StatusCode::BAD_REQUEST,
            RegistryError::HttpStatus(400 | 422) => StatusCode::BAD_REQUEST,
            RegistryError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            RegistryError::HttpStatus(429 | 503)
            | RegistryError::Overloaded(_)
            | RegistryError::LocalLookup(_)
            | RegistryError::LocalIndexBehind(_) => StatusCode::SERVICE_UNAVAILABLE,
            RegistryError::InvalidBaseUrl(_)
            | RegistryError::Transport(_)
            | RegistryError::HttpStatus(_)
            | RegistryError::InvalidResponse(_) => StatusCode::BAD_GATEWAY,
        };
        let body = match &error {
            RegistryError::InvalidRequest(_)
            | RegistryError::HttpStatus(_)
            | RegistryError::Overloaded(_) => error.to_string(),
            RegistryError::LocalIndexBehind(_) => {
                "listed assets are not yet indexed by this server; retry shortly".to_string()
            }
            // Dependency and local-index details stay in the server log.
            RegistryError::LocalLookup(_)
            | RegistryError::InvalidBaseUrl(_)
            | RegistryError::Transport(_)
            | RegistryError::InvalidResponse(_)
            | RegistryError::Timeout(_) => "asset registry unavailable".to_string(),
        };
        HttpError(status, body)
    }
}

/// Parse the txid out of a `MissingTxo` outpoint string. Elements prefixes its outpoint
/// display with `[elements]`.
fn missing_txo_txid(missing: &str) -> Option<Txid> {
    let (txid, _) = missing.rsplit_once(':')?;
    Txid::from_str(txid.strip_prefix("[elements]").unwrap_or(txid)).ok()
}

impl From<String> for HttpError {
    fn from(msg: String) -> Self {
        HttpError(StatusCode::BAD_REQUEST, msg)
    }
}
impl From<ParseIntError> for HttpError {
    fn from(_e: ParseIntError) -> Self {
        //HttpError::from(e.description().to_string())
        HttpError::from("Invalid number".to_string())
    }
}
impl From<HashError> for HttpError {
    fn from(_e: HashError) -> Self {
        //HttpError::from(e.description().to_string())
        HttpError::from("Invalid hash string".to_string())
    }
}
impl From<hex::HexToBytesError> for HttpError {
    fn from(_e: hex::HexToBytesError) -> Self {
        //HttpError::from(e.description().to_string())
        HttpError::from("Invalid hex string".to_string())
    }
}
impl From<hex::HexToArrayError> for HttpError {
    fn from(_e: hex::HexToArrayError) -> Self {
        //HttpError::from(e.description().to_string())
        HttpError::from("Invalid hex string".to_string())
    }
}
impl From<errors::Error> for HttpError {
    fn from(e: errors::Error) -> Self {
        warn!("errors::Error: {:?}", e);
        // Downstream daemon failures are ours, not the client's: answering them with the
        // default 400 would tell callers (and caches, and load balancers) that a perfectly
        // valid request was malformed.
        match e.kind() {
            // We refused to queue any deeper for the daemon. Retrying later may well work.
            errors::ErrorKind::DaemonBusy(_) => {
                return HttpError(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
            }
            // The daemon answered 503 (a full -rpcworkqueue). Retrying later may well work.
            errors::ErrorKind::DaemonOverloaded(_) => {
                return HttpError(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
            }
            // The daemon could not be reached, or did not answer within the client-facing
            // timeout (see DAEMON_PROXY_RPC_TIMEOUT).
            errors::ErrorKind::DaemonUnavailable(_) => {
                return HttpError(StatusCode::GATEWAY_TIMEOUT, e.to_string())
            }
            // -28 is bitcoind's "still warming up". Client-proxied requests are no longer
            // retried until it finishes, so report it as a transient server-side condition.
            errors::ErrorKind::RpcError(-28, _, _) => {
                return HttpError(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
            }
            _ => (),
        }
        match e.description().to_string().as_ref() {
            "getblock RPC error: {\"code\":-5,\"message\":\"Block not found\"}" => {
                HttpError::not_found("Block not found".to_string())
            }
            _ => HttpError::from(e.to_string()),
        }
    }
}
impl From<serde_json::Error> for HttpError {
    fn from(e: serde_json::Error) -> Self {
        HttpError::from(e.to_string())
    }
}
impl From<encode::Error> for HttpError {
    fn from(e: encode::Error) -> Self {
        HttpError::from(e.to_string())
    }
}
impl From<std::string::FromUtf8Error> for HttpError {
    fn from(e: std::string::FromUtf8Error) -> Self {
        HttpError::from(e.to_string())
    }
}

#[cfg(not(feature = "liquid"))]
impl From<address::ParseError> for HttpError {
    fn from(e: address::ParseError) -> Self {
        HttpError::from(e.to_string())
    }
}

#[cfg(feature = "liquid")]
impl From<address::AddressError> for HttpError {
    fn from(e: address::AddressError) -> Self {
        HttpError::from(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "liquid")]
    use crate::elements::RegistryError;
    #[cfg(feature = "liquid")]
    use crate::rest::classify_asset_registry_request;
    use crate::rest::{
        is_block_template_request, method_label, script_route, ttl_by_confirmations, HttpError,
        TTL_LONG, TTL_SHORT,
    };
    use crate::{errors, errors::ErrorKind};
    use http_body_util::BodyExt;
    use hyper::{Method, StatusCode};
    use serde_json::Value;
    use std::collections::HashMap;

    #[cfg(feature = "liquid")]
    #[test]
    fn malformed_confidential_address_returns_bad_request() {
        use bitcoin::bech32::{ByteIterExt, Fe32, Fe32IterExt};
        use elements::blech32::Blech32m;

        let network = crate::chain::Network::Liquid;
        let hrp = network.address_params().blech_hrp;
        // A checksummed v1 address with only 32 bytes of payload cannot contain
        // the required 33-byte blinding public key.
        let addr: String = IntoIterator::into_iter([0u8; 32])
            .bytes_to_fes()
            .with_checksum::<Blech32m>(&hrp)
            .with_witness_version(Fe32::P)
            .chars()
            .collect();
        let error = super::address_to_scripthash(&addr, network).unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
    }

    fn request_metrics() -> std::sync::Arc<super::RestMetrics> {
        std::sync::Arc::new(super::RestMetrics::new(&crate::metrics::Metrics::new(
            "127.0.0.1:0".parse().unwrap(),
        )))
    }

    #[tokio::test]
    async fn cancelled_request_metrics_wait_for_blocking_work() {
        let metrics = request_metrics();
        let state = super::RequestState::new(metrics.clone(), &Method::GET);
        let worker_state = state.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            worker_state.set_route("blocks/tip/height");
            started_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            drop(worker_state);
        });
        let service = tokio::spawn(async move {
            // Own the state across the await, as the real service does.
            worker.await.unwrap();
            state.set_status(StatusCode::OK);
        });
        started_rx.await.unwrap();
        service.abort();
        assert!(service.await.unwrap_err().is_cancelled());
        let histogram = metrics
            .duration
            .with_label_values(&["GET", "blocks/tip/height", "499"]);
        assert_eq!(metrics.in_flight.get(), 1);
        assert_eq!(histogram.get_sample_count(), 0);
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while metrics.in_flight.get() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(histogram.get_sample_count(), 1);
        assert!(histogram.get_sample_sum() > 0.0);
    }

    #[tokio::test]
    async fn disconnected_socket_records_cancelled_work() {
        use std::io::Write;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        let metrics = request_metrics();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let signals = Arc::new(Mutex::new(Some((started_tx, release_rx))));
        let service_metrics = metrics.clone();
        let service =
            hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let state = super::RequestState::new(service_metrics.clone(), req.method());
                let signals = signals.lock().unwrap().take().unwrap();
                async move {
                    req.into_body().collect().await.unwrap();
                    let worker_state = state.clone();
                    tokio::task::spawn_blocking(move || {
                        worker_state.set_route("slow");
                        signals.0.send(()).unwrap();
                        signals.1.recv_timeout(Duration::from_secs(10)).unwrap();
                        drop(worker_state);
                    })
                    .await
                    .unwrap();
                    state.set_status(StatusCode::OK);
                    Ok::<_, hyper::Error>(hyper::Response::new(http_body_util::Full::new(
                        hyper::body::Bytes::new(),
                    )))
                }
            });
        let connection = tokio::spawn(async move {
            super::ServerBuilder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await
        });
        client
            .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), started_rx)
            .await
            .unwrap()
            .unwrap();
        client.shutdown(std::net::Shutdown::Both).unwrap();
        drop(client);
        // Waiting for the connection to terminate proves Hyper dropped the service
        // future, while the signalled blocking handler is still held open.
        let _ = tokio::time::timeout(Duration::from_secs(10), connection)
            .await
            .unwrap()
            .unwrap();
        let histogram = metrics.duration.with_label_values(&["GET", "slow", "499"]);
        assert_eq!(metrics.in_flight.get(), 1);
        assert_eq!(histogram.get_sample_count(), 0);
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while metrics.in_flight.get() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(histogram.get_sample_count(), 1);
    }

    #[test]
    fn request_metrics_record_completion_once_after_last_owner() {
        let metrics = request_metrics();
        let state = super::RequestState::new(metrics.clone(), &Method::GET);
        let worker = state.clone();
        worker.set_route("blocks/tip/height");
        drop(worker);
        assert_eq!(metrics.in_flight.get(), 1);
        state.set_status(StatusCode::OK);
        drop(state);
        assert_eq!(metrics.in_flight.get(), 0);
        assert_eq!(
            metrics
                .duration
                .with_label_values(&["GET", "blocks/tip/height", "200"])
                .get_sample_count(),
            1
        );
        assert_eq!(
            metrics
                .duration
                .with_label_values(&["GET", "blocks/tip/height", "499"])
                .get_sample_count(),
            0
        );
    }

    #[test]
    fn request_metrics_record_cancellation_before_and_after_routing() {
        for route in [super::ROUTE_UNKNOWN, "block-template"] {
            let metrics = request_metrics();
            let state = super::RequestState::new(metrics.clone(), &Method::GET);
            state.set_route(route);
            drop(state);
            assert_eq!(metrics.in_flight.get(), 0);
            assert_eq!(
                metrics
                    .duration
                    .with_label_values(&["GET", route, "499"])
                    .get_sample_count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn request_metrics_preserve_route_after_handler_panic() {
        let metrics = request_metrics();
        let state = super::RequestState::new(metrics.clone(), &Method::GET);
        let worker = state.clone();
        let result = tokio::task::spawn_blocking(move || {
            worker.set_route("blocks/tip/height");
            panic!("test handler panic");
        })
        .await;
        assert!(result.unwrap_err().is_panic());
        assert_eq!(metrics.in_flight.get(), 1);
        state.set_status(StatusCode::INTERNAL_SERVER_ERROR);
        drop(state);
        assert_eq!(metrics.in_flight.get(), 0);
        assert_eq!(
            metrics
                .duration
                .with_label_values(&["GET", "blocks/tip/height", "500"])
                .get_sample_count(),
            1
        );
    }

    #[test]
    fn ttl_by_confirmations_survives_a_reorg_race() {
        assert_eq!(ttl_by_confirmations(110, 100), TTL_LONG);
        assert_eq!(ttl_by_confirmations(105, 100), TTL_SHORT);
        assert_eq!(ttl_by_confirmations(99, 100), TTL_SHORT);
    }

    #[cfg(feature = "liquid")]
    #[test]
    fn registry_errors_map_to_gateway_statuses() {
        assert_eq!(
            HttpError::from_registry_error(RegistryError::Timeout("timeout".to_string())).0,
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_eq!(
            HttpError::from_registry_error(RegistryError::HttpStatus(503)).0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            HttpError::from_registry_error(RegistryError::HttpStatus(400)).0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            HttpError::from_registry_error(RegistryError::HttpStatus(422)).0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            HttpError::from_registry_error(RegistryError::Overloaded("busy".to_string())).0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let HttpError(status, body) = HttpError::from_registry_error(RegistryError::LocalLookup(
            "/private/db/path failed".to_string(),
        ));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "asset registry unavailable");
        assert!(!body.contains("/private/db/path"));
        let HttpError(status, body) = HttpError::from_registry_error(
            RegistryError::LocalIndexBehind("count='1' first_asset_ids='00'".to_string()),
        );
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body,
            "listed assets are not yet indexed by this server; retry shortly"
        );
        assert_eq!(
            HttpError::from_registry_error(RegistryError::InvalidResponse("bad json".to_string()))
                .0,
            StatusCode::BAD_GATEWAY
        );
    }

    #[cfg(feature = "liquid")]
    #[test]
    fn registry_internal_error_bodies_are_generic() {
        let errors = [
            (
                RegistryError::Transport(
                    "connect error for http://registry.example:9090/foo".to_string(),
                ),
                StatusCode::BAD_GATEWAY,
            ),
            (
                RegistryError::InvalidBaseUrl(
                    "bad base URL http://registry.example:9090/foo".to_string(),
                ),
                StatusCode::BAD_GATEWAY,
            ),
            (
                RegistryError::InvalidResponse(
                    "invalid response from http://registry.example:9090/foo".to_string(),
                ),
                StatusCode::BAD_GATEWAY,
            ),
            (
                RegistryError::Timeout(
                    "timeout requesting http://registry.example:9090/foo".to_string(),
                ),
                StatusCode::GATEWAY_TIMEOUT,
            ),
        ];

        for (error, expected_status) in errors {
            let HttpError(status, body) = HttpError::from_registry_error(error);
            assert_eq!(status, expected_status);
            assert_eq!(body, "asset registry unavailable");
            assert!(!body.contains("registry.example"));
            assert!(!body.contains("9090"));
        }
    }

    #[cfg(feature = "liquid")]
    #[test]
    fn registry_invalid_request_body_echoes_message() {
        let HttpError(status, body) = HttpError::from_registry_error(
            RegistryError::InvalidRequest("invalid asset registry filter".to_string()),
        );

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, "invalid asset registry filter");
    }

    #[cfg(feature = "liquid")]
    #[test]
    fn decimal_asset_amounts_are_formatted_without_overflow_or_rounding() {
        assert_eq!(super::format_decimal_amount(1_500_000_000, 10), "0.15");
        assert_eq!(super::format_decimal_amount(1, 18), "0.000000000000000001");
        assert_eq!(
            super::format_decimal_amount(u64::MAX, 18),
            "18.446744073709551615"
        );
        assert_eq!(super::format_decimal_amount(0, 18), "0");
    }

    #[test]
    fn async_routes_are_kept_on_the_async_runtime() {
        let is_async = |method: Method, uri: &str| {
            let uri = uri.parse::<hyper::Uri>().unwrap();
            let is_async = is_block_template_request(&method, &uri);
            #[cfg(feature = "liquid")]
            let is_async = is_async || classify_asset_registry_request(&method, &uri).is_some();
            is_async
        };

        assert!(is_async(Method::GET, "/block-template"));
        assert!(is_async(Method::GET, "/block-template?ignored=1"));

        assert!(!is_async(Method::GET, "/block-template/"));
        assert!(!is_async(Method::GET, "/block-template/extra"));
        assert!(!is_async(Method::POST, "/block-template"));

        #[cfg(feature = "liquid")]
        {
            assert!(is_async(Method::GET, "/assets/registry"));
            assert!(is_async(Method::GET, "/assets/registry?limit=5"));
            assert!(is_async(Method::GET, "/asset/asset-id"));
            assert!(is_async(Method::GET, "/asset/asset-id/supply/decimal"));
            assert!(!is_async(Method::POST, "/assets/registry"));
            assert!(!is_async(Method::GET, "/assets/registry/"));
            assert!(!is_async(Method::GET, "/asset/asset-id/supply"));
            assert!(!is_async(Method::GET, "/asset/asset-id/txs"));
        }

        assert!(!is_async(Method::GET, "/blocks/tip/height"));
        assert!(!is_async(Method::POST, "/tx"));
    }

    #[test]
    fn method_label_is_bounded() {
        assert_eq!(method_label(&Method::GET), "GET");
        assert_eq!(method_label(&Method::POST), "POST");
        assert_eq!(method_label(&Method::OPTIONS), "OPTIONS");
        let custom = Method::from_bytes(b"ARBITRARY-CLIENT-METHOD").unwrap();
        assert_eq!(method_label(&custom), "other");
    }

    #[test]
    fn script_route_follows_script_type() {
        let route =
            |script_type| script_route(script_type, "address/:address", "scripthash/:scripthash");
        assert_eq!(route("address"), "address/:address");
        assert_eq!(route("scripthash"), "scripthash/:scripthash");
    }

    #[test]
    fn daemon_failures_map_to_gateway_statuses() {
        // A client-proxied daemon failure is a downstream problem, so it must not be
        // reported as a 400 (which would blame - and let caches memoize - a valid request).
        let busy = HttpError::from(errors::Error::from(ErrorKind::DaemonBusy(
            "all 8 client RPC slots are in use".to_string(),
        )));
        assert_eq!(busy.0, StatusCode::SERVICE_UNAVAILABLE);

        let unavailable = HttpError::from(errors::Error::from(ErrorKind::DaemonUnavailable(
            "sendrawtransaction failed".to_string(),
        )));
        assert_eq!(unavailable.0, StatusCode::GATEWAY_TIMEOUT);

        // bitcoind answered 503 (full -rpcworkqueue): transient, so 503 rather than 504.
        let overloaded = HttpError::from(errors::Error::from(ErrorKind::DaemonOverloaded(
            "sendrawtransaction failed".to_string(),
        )));
        assert_eq!(overloaded.0, StatusCode::SERVICE_UNAVAILABLE);

        // bitcoind still warming up: transient, and no longer retried for client requests.
        let warming_up = HttpError::from(errors::Error::from(ErrorKind::RpcError(
            -28,
            "Loading block index...".to_string(),
            "sendrawtransaction".to_string(),
        )));
        assert_eq!(warming_up.0, StatusCode::SERVICE_UNAVAILABLE);

        // Unrelated daemon errors keep their existing 400 mapping.
        let rejected = HttpError::from(errors::Error::from(ErrorKind::RpcError(
            -26,
            "min relay fee not met".to_string(),
            "sendrawtransaction".to_string(),
        )));
        assert_eq!(rejected.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn storage_lookup_failures_are_unavailable() {
        let missing = HttpError::lookup(errors::Error::from(ErrorKind::MissingTxo(
            "abc:0".to_string(),
        )));
        assert_eq!(missing.0, StatusCode::SERVICE_UNAVAILABLE);

        let corrupt = HttpError::lookup(errors::Error::from("failed to parse TxOut"));
        assert_eq!(corrupt.0, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn block_page_errors_distinguish_invalid_index_from_storage_failure() {
        let invalid = HttpError::block_txs(errors::Error::from(ErrorKind::InvalidParams(
            "start index out of range".to_string(),
        )));
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.1, "start index out of range");

        let storage = HttpError::block_txs(errors::Error::from("missing indexed transaction"));
        assert_eq!(storage.0, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn test_parse_query_param() {
        let mut query_params = HashMap::new();

        query_params.insert("limit", "10");
        let limit = query_params
            .get("limit")
            .map_or(10u32, |el| el.parse().unwrap_or(10u32))
            .min(30u32);
        assert_eq!(10, limit);

        query_params.insert("limit", "100");
        let limit = query_params
            .get("limit")
            .map_or(10u32, |el| el.parse().unwrap_or(10u32))
            .min(30u32);
        assert_eq!(30, limit);

        query_params.insert("limit", "5");
        let limit = query_params
            .get("limit")
            .map_or(10u32, |el| el.parse().unwrap_or(10u32))
            .min(30u32);
        assert_eq!(5, limit);

        query_params.insert("limit", "aaa");
        let limit = query_params
            .get("limit")
            .map_or(10u32, |el| el.parse().unwrap_or(10u32))
            .min(30u32);
        assert_eq!(10, limit);

        query_params.remove("limit");
        let limit = query_params
            .get("limit")
            .map_or(10u32, |el| el.parse().unwrap_or(10u32))
            .min(30u32);
        assert_eq!(10, limit);
    }

    #[test]
    fn test_parse_value_param() {
        let v: Value = json!({ "confirmations": 10 });

        let confirmations = v
            .get("confirmations")
            .and_then(|el| el.as_u64())
            .ok_or(HttpError::from(
                "confirmations absent or not a u64".to_string(),
            ))
            .unwrap();

        assert_eq!(10, confirmations);

        let err = v
            .get("notexist")
            .and_then(|el| el.as_u64())
            .ok_or(HttpError::from("notexist absent or not a u64".to_string()));

        assert!(err.is_err());
    }

    #[test]
    fn test_getblocktemplate_rpc_error() {
        let err: errors::Error = errors::ErrorKind::RpcError(
            -8,
            "getblocktemplate must be called with the segwit rule set".to_string(),
            "getblocktemplate".to_string(),
        )
        .into();
        assert_eq!(
            super::getblocktemplate_rpc_error(&err),
            Some((
                -8,
                "getblocktemplate must be called with the segwit rule set".to_string()
            ))
        );

        let other_method: errors::Error =
            errors::ErrorKind::RpcError(-5, "Block not found".to_string(), "getblock".to_string())
                .into();
        assert_eq!(super::getblocktemplate_rpc_error(&other_method), None);

        let elements_err: errors::Error = errors::ErrorKind::RpcError(
            -28,
            "warming up".to_string(),
            "getnewblockhex".to_string(),
        )
        .into();
        assert_eq!(
            super::getblocktemplate_rpc_error(&elements_err),
            Some((-28, "warming up".to_string()))
        );
    }

    #[tokio::test]
    async fn test_getblocktemplate_response_no_store_errors() {
        let warmup: errors::Error = errors::ErrorKind::RpcError(
            -28,
            "warming up".to_string(),
            "getblocktemplate".to_string(),
        )
        .into();
        let response = super::getblocktemplate_response(Err(warmup)).unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"].as_i64(), Some(-28));
        assert_eq!(body["error"]["message"].as_str(), Some("warming up"));

        let connection: errors::Error =
            errors::ErrorKind::Connection("daemon unavailable".to_string()).into();
        let response = super::getblocktemplate_response(Err(connection)).unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"daemon unavailable");

        for message in [
            "invalid getnewblockhex block hex",
            "daemon returned a stale or competing block template twice",
        ] {
            let error: errors::Error = message.into();
            let response = super::getblocktemplate_response(Err(error)).unwrap();
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(
                response
                    .headers()
                    .get("cache-control")
                    .and_then(|value| value.to_str().ok()),
                Some("no-store")
            );
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&body[..], message.as_bytes());
        }
    }
}

#[cfg(test)]
#[path = "rest/mempool_tests.rs"]
mod mempool_tests;
