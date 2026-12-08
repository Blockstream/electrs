use arraydeque::{ArrayDeque, Wrapping};
use error_chain::ChainedError;
use itertools::{Either, Itertools};

#[cfg(not(feature = "liquid"))]
use bitcoin::consensus::encode::serialize;
use electrs_macros::trace;
#[cfg(feature = "liquid")]
use elements::{encode::serialize, AssetId};

use std::collections::{hash_map::Entry, BTreeSet, HashMap, HashSet};
use std::iter::FromIterator;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::chain::{deserialize, BlockHash, Network, OutPoint, Transaction, TxOut, Txid};
use crate::config::Config;
use crate::daemon::Daemon;
use crate::errors::*;
use crate::metrics::{Counter, GaugeVec, HistogramOpts, HistogramVec, MetricOpts, Metrics};
use crate::new_index::{
    compute_script_hash, schema::FullHash, ChainQuery, FundingInfo, GetAmountVal, ScriptStats,
    SpendingInfo, SpendingInput, TxHistoryInfo, Utxo,
};
use crate::util::fees::{make_fee_histogram, TxFeeInfo};
use crate::util::{extract_tx_prevouts, full_hash, get_prev_outpoints, is_spendable, Bytes};

#[cfg(feature = "liquid")]
use crate::elements::asset;

const RECENT_TXS_SIZE: usize = 10;
const BACKLOG_STATS_TTL: u64 = 10;
const MAX_TOUCHED_ENTRIES: usize = 200_000;
const TOUCHED_EPOCH_WINDOW: u64 = 720;

/// Bounded per-scripthash touch log for delta-driven Electrum subscription updates.
///
/// Invariant: for every scripthash touched at epoch `e > floor`, `entries.get(&sh)`
/// is `Some(&e')` with `e' >= e`. Therefore:
/// - if `since < floor`, a caller must fall back to a full scan;
/// - if `since >= floor`, every touch strictly after `since` is present in `entries`.
struct TouchedTracker {
    entries: HashMap<FullHash, u64>,
    epoch: u64,
    floor: u64,
    max_entries: usize,
    epoch_window: u64,
}

impl TouchedTracker {
    fn new(max_entries: usize, epoch_window: u64) -> Self {
        Self {
            entries: HashMap::new(),
            epoch: 0,
            floor: 0,
            max_entries,
            epoch_window,
        }
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn advance_epoch(&mut self) {
        self.epoch += 1;
    }

    fn record(&mut self, scripthash: FullHash) {
        // If this epoch already hit the hard cap and advanced `floor == epoch`,
        // every connection from an earlier epoch will already fall back to a
        // full scan; skip further inserts in this epoch.
        if self.floor == self.epoch {
            return;
        }
        if let Some(entry) = self.entries.get_mut(&scripthash) {
            *entry = self.epoch;
            return;
        }
        if self.entries.len() >= self.max_entries {
            let age_floor = self.epoch.saturating_sub(self.epoch_window);
            if age_floor > self.floor {
                self.entries.retain(|_, e| *e > age_floor);
                self.floor = age_floor;
            }
            // Enforce a hard cap with amortized headroom: if age-based pruning did
            // not free at least 25% of capacity (e.g. a high-churn burst within the
            // window), clear the map and advance `floor` to `epoch` so connections
            // fall back to one full scan instead of running `retain` on every mutation.
            let target_after_prune = self.max_entries.saturating_mul(3) / 4;
            if self.entries.len() > target_after_prune || self.entries.len() >= self.max_entries {
                self.entries.clear();
                self.floor = self.epoch;
                return;
            }
        }
        self.entries.insert(scripthash, self.epoch);
    }

    fn can_delta_from(&self, since: u64) -> bool {
        since >= self.floor
    }

    fn is_touched_since(&self, scripthash: &FullHash, since: u64) -> bool {
        debug_assert!(since >= self.floor);
        self.entries.get(scripthash).map_or(false, |e| *e > since)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MempoolSyncStatus {
    Synced,
    TipMoved,
    FailedToIndex,
}

pub struct Mempool {
    chain: Arc<ChainQuery>,
    config: Arc<Config>,
    txstore: HashMap<Txid, Transaction>,
    feeinfo: HashMap<Txid, TxFeeInfo>,
    // Map txid -> scripthashes touched, to prune efficiently on eviction.
    tx_scripthashes: HashMap<Txid, Vec<FullHash>>,
    // Delta tracking for electrum subscription updates: scripthash -> last epoch touched.
    touched: TouchedTracker,
    history: HashMap<FullHash, Vec<TxHistoryInfo>>, // ScriptHash -> {history_entries}
    edges: HashMap<OutPoint, (Txid, u32)>,          // OutPoint -> (spending_txid, spending_vin)
    recent: ArrayDeque<TxOverview, RECENT_TXS_SIZE, Wrapping>, // The N most recent txs to enter the mempool
    backlog_stats: (BacklogStats, Instant),

    // monitoring
    latency: HistogramVec,         // mempool requests latency
    delta: HistogramVec,           // # of added/removed txs
    count: GaugeVec,               // current state of the mempool
    sync_failed_to_index: Counter, // # of times a mempool sync failed to index fetched txs

    // elements only
    #[cfg(feature = "liquid")]
    pub asset_history: HashMap<AssetId, Vec<TxHistoryInfo>>,
    #[cfg(feature = "liquid")]
    pub asset_issuance: HashMap<AssetId, asset::AssetRow>,
}

// A simplified transaction view used for the list of most recent transactions
#[derive(Serialize)]
pub struct TxOverview {
    txid: Txid,
    fee: u64,
    vsize: u64,
    #[cfg(not(feature = "liquid"))]
    value: u64,
    #[cfg(feature = "liquid")]
    discount_vsize: u64,
}

impl Mempool {
    pub fn new(chain: Arc<ChainQuery>, metrics: &Metrics, config: Arc<Config>) -> Self {
        Mempool {
            chain,
            config,
            txstore: HashMap::new(),
            feeinfo: HashMap::new(),
            tx_scripthashes: HashMap::new(),
            touched: TouchedTracker::new(MAX_TOUCHED_ENTRIES, TOUCHED_EPOCH_WINDOW),
            history: HashMap::new(),
            edges: HashMap::new(),
            recent: ArrayDeque::new(),
            backlog_stats: (
                BacklogStats::default(),
                Instant::now()
                    .checked_sub(Duration::from_secs(BACKLOG_STATS_TTL))
                    .unwrap_or_else(Instant::now),
            ),
            latency: metrics.histogram_vec(
                HistogramOpts::new("mempool_latency", "Mempool requests latency (in seconds)"),
                &["part"],
            ),
            delta: metrics.histogram_vec(
                HistogramOpts::new("mempool_delta", "# of transactions added/removed"),
                &["type"],
            ),
            count: metrics.gauge_vec(
                MetricOpts::new("mempool_count", "# of elements currently at the mempool"),
                &["type"],
            ),
            sync_failed_to_index: metrics.counter(MetricOpts::new(
                "mempool_sync_failed_to_index",
                "# of times a mempool sync failed to index fetched transactions",
            )),

            #[cfg(feature = "liquid")]
            asset_history: HashMap::new(),
            #[cfg(feature = "liquid")]
            asset_issuance: HashMap::new(),
        }
    }

    pub fn network(&self) -> Network {
        self.config.network_type
    }

    pub fn lookup_txn(&self, txid: &Txid) -> Option<Transaction> {
        self.txstore.get(txid).cloned()
    }

    pub fn lookup_raw_txn(&self, txid: &Txid) -> Option<Bytes> {
        self.txstore.get(txid).map(serialize)
    }

    #[trace]
    pub fn lookup_spend(&self, outpoint: &OutPoint) -> Option<SpendingInput> {
        self.edges.get(outpoint).map(|(txid, vin)| SpendingInput {
            txid: *txid,
            vin: *vin,
            confirmed: None,
        })
    }

    pub fn has_spend(&self, outpoint: &OutPoint) -> bool {
        self.edges.contains_key(outpoint)
    }

    pub fn get_tx_fee(&self, txid: &Txid) -> Option<u64> {
        Some(self.feeinfo.get(txid)?.fee)
    }

    #[trace]
    pub fn has_unconfirmed_parents(&self, txid: &Txid) -> bool {
        let tx = match self.txstore.get(txid) {
            Some(tx) => tx,
            None => return false,
        };
        tx.input
            .iter()
            .any(|txin| self.txstore.contains_key(&txin.previous_output.txid))
    }

    #[trace]
    pub fn history(&self, scripthash: &[u8], limit: usize) -> Vec<Transaction> {
        let _timer = self.latency.with_label_values(&["history"]).start_timer();
        self.history
            .get(scripthash)
            .map_or_else(|| vec![], |entries| self._history(entries, limit))
    }

    #[trace]
    fn _history(&self, entries: &[TxHistoryInfo], limit: usize) -> Vec<Transaction> {
        entries
            .iter()
            .map(|e| e.get_txid())
            .unique()
            .take(limit)
            .map(|txid| self.txstore.get(&txid).expect("missing mempool tx"))
            .cloned()
            .collect()
    }

    #[trace]
    pub fn history_txids(&self, scripthash: &[u8], limit: usize) -> Vec<Txid> {
        let _timer = self
            .latency
            .with_label_values(&["history_txids"])
            .start_timer();
        match self.history.get(scripthash) {
            None => vec![],
            Some(entries) => entries
                .iter()
                .map(|e| e.get_txid())
                .unique()
                .take(limit)
                .collect(),
        }
    }

    #[trace]
    pub fn utxo(&self, scripthash: &[u8]) -> Result<Vec<Utxo>> {
        let _timer = self.latency.with_label_values(&["utxo"]).start_timer();
        let entries = match self.history.get(scripthash) {
            None => return Ok(vec![]),
            Some(entries) => entries,
        };
        ensure!(
            entries.len() <= self.config.utxos_checkpoint_limit,
            ErrorKind::TooBigHistory
        );

        Ok(entries
            .iter()
            .filter_map(|entry| match entry {
                TxHistoryInfo::Funding(info) => {
                    // Liquid requires some additional information from the txo that's not available in the TxHistoryInfo index.
                    #[cfg(feature = "liquid")]
                    let txo = self
                        .lookup_txo(&entry.get_funded_outpoint())
                        .expect("missing txo");

                    Some(Utxo {
                        txid: deserialize(&info.txid).expect("invalid txid"),
                        vout: info.vout,
                        value: info.value,
                        confirmed: None,

                        #[cfg(feature = "liquid")]
                        asset: txo.asset,
                        #[cfg(feature = "liquid")]
                        nonce: txo.nonce,
                        #[cfg(feature = "liquid")]
                        witness: txo.witness,
                    })
                }
                TxHistoryInfo::Spending(_) => None,
                #[cfg(feature = "liquid")]
                TxHistoryInfo::Issuing(_)
                | TxHistoryInfo::Burning(_)
                | TxHistoryInfo::Pegin(_)
                | TxHistoryInfo::Pegout(_) => unreachable!(),
            })
            .filter(|utxo| !self.has_spend(&OutPoint::from(utxo)))
            .collect())
    }

    #[trace]
    // @XXX avoid code duplication with ChainQuery::stats()?
    pub fn stats(&self, scripthash: &[u8]) -> Result<ScriptStats> {
        let _timer = self.latency.with_label_values(&["stats"]).start_timer();
        let mut stats = ScriptStats::default();
        let mut seen_txids = HashSet::new();

        let entries = match self.history.get(scripthash) {
            None => return Ok(stats),
            Some(entries) => entries,
        };
        ensure!(
            entries.len() <= self.config.utxos_checkpoint_limit,
            ErrorKind::TooBigHistory
        );

        for entry in entries {
            if seen_txids.insert(entry.get_txid()) {
                stats.tx_count += 1;
            }

            match entry {
                #[cfg(not(feature = "liquid"))]
                TxHistoryInfo::Funding(info) => {
                    stats.funded_txo_count += 1;
                    stats.funded_txo_sum += info.value;
                }

                #[cfg(not(feature = "liquid"))]
                TxHistoryInfo::Spending(info) => {
                    stats.spent_txo_count += 1;
                    stats.spent_txo_sum += info.value;
                }

                // Elements
                #[cfg(feature = "liquid")]
                TxHistoryInfo::Funding(_) => {
                    stats.funded_txo_count += 1;
                }
                #[cfg(feature = "liquid")]
                TxHistoryInfo::Spending(_) => {
                    stats.spent_txo_count += 1;
                }
                #[cfg(feature = "liquid")]
                TxHistoryInfo::Issuing(_)
                | TxHistoryInfo::Burning(_)
                | TxHistoryInfo::Pegin(_)
                | TxHistoryInfo::Pegout(_) => unreachable!(),
            };
        }

        Ok(stats)
    }

    #[trace]
    // Get all txids in the mempool
    pub fn txids(&self) -> Vec<&Txid> {
        let _timer = self.latency.with_label_values(&["txids"]).start_timer();
        self.txstore.keys().collect()
    }

    #[trace]
    // Get an overview of the most recent transactions
    pub fn recent_txs_overview(&self) -> Vec<&TxOverview> {
        // We don't bother ever deleting elements from the recent list.
        // It may contain outdated txs that are no longer in the mempool,
        // until they get pushed out by newer transactions.
        self.recent.iter().collect()
    }

    #[trace]
    pub fn backlog_stats(&self) -> &BacklogStats {
        &self.backlog_stats.0
    }

    #[trace]
    pub fn txids_set(&self) -> HashSet<Txid> {
        return HashSet::from_iter(self.txstore.keys().cloned());
    }

    #[trace]
    pub fn update_backlog_stats(&mut self) {
        let _timer = self
            .latency
            .with_label_values(&["update_backlog_stats"])
            .start_timer();
        let feeinfo: Vec<&TxFeeInfo> = self.feeinfo.values().collect();
        self.backlog_stats = (BacklogStats::from_feeinfo_slice(&feeinfo), Instant::now());
    }

    /// Ensure a single transaction (e.g. a broadcast one) is in the mempool. Fails if the txid is not
    /// already indexed and cannot be fetched from the daemon.
    #[trace]
    pub fn ensure_tx(mempool: &RwLock<Mempool>, daemon: &Daemon, txid: Txid) -> Result<()> {
        Self::ensure_txs_with(mempool, daemon, &[txid], HashMap::new())
    }

    /// Ensure multiple transactions (e.g. an accepted package) are in the mempool in a single batch,
    /// so that interdependent parent/child txs are linked within the same `add` call.
    pub fn ensure_txs(mempool: &RwLock<Mempool>, daemon: &Daemon, txids: &[Txid]) -> Result<()> {
        Self::ensure_txs_with(mempool, daemon, txids, HashMap::new())
    }

    /// Like `ensure_txs`, but takes the transactions found in `known` as-is instead of fetching
    /// them from the daemon. Fails if any txid could not be fetched or indexed.
    pub fn ensure_txs_with(
        mempool: &RwLock<Mempool>,
        daemon: &Daemon,
        txids: &[Txid],
        known: HashMap<Txid, Transaction>,
    ) -> Result<()> {
        let unavailable = Self::add_missing(mempool, daemon, txids, known)?;
        if !unavailable.is_empty() {
            bail!(
                "cannot find {} of {} mempool txids first='{}'",
                unavailable.len(),
                txids.len(),
                unavailable[0]
            );
        }
        Ok(())
    }

    /// Fetch and index the given txids that are not yet in the local mempool, returning the ones
    /// that could not be fetched. The daemon RPCs run without holding the mempool lock, so they
    /// never block concurrent readers; the write lock is only taken to insert.
    fn add_missing(
        mempool: &RwLock<Mempool>,
        daemon: &Daemon,
        txids: &[Txid],
        mut known: HashMap<Txid, Transaction>,
    ) -> Result<Vec<Txid>> {
        let missing: Vec<Txid> = {
            let mempool = mempool.read().unwrap_or_else(|e| e.into_inner());
            txids
                .iter()
                .copied()
                .filter(|txid| mempool.txstore.get(txid).is_none())
                .collect()
        };

        let mut txs_map = HashMap::new();
        let mut unavailable = Vec::new();
        for txid in missing {
            if let Some(tx) = known.remove(&txid) {
                txs_map.insert(txid, tx);
                continue;
            }
            match daemon.getmempooltx(&txid) {
                Ok(tx) => {
                    txs_map.insert(txid, tx);
                }
                Err(e) => {
                    warn!("cannot find mempool txid='{}': e='{}'", txid, e);
                    unavailable.push(txid);
                }
            }
        }

        if !txs_map.is_empty() {
            let mut mempool = mempool.write().unwrap_or_else(|e| e.into_inner());
            // update() may have indexed some of these while we were fetching
            txs_map.retain(|txid, _| mempool.txstore.get(txid).is_none());
            if !txs_map.is_empty() {
                mempool.add(txs_map)?;
            }
        }
        Ok(unavailable)
    }

    #[trace]
    fn add(&mut self, txs_map: HashMap<Txid, Transaction>) -> Result<()> {
        self.delta
            .with_label_values(&["add"])
            .observe(txs_map.len() as f64);
        let _timer = self.latency.with_label_values(&["add"]).start_timer();

        let spent_prevouts = get_prev_outpoints(txs_map.values());

        // Lookup spent prevouts that were funded within the same `add` batch
        let mut txos = HashMap::new();
        let remain_prevouts = spent_prevouts
            .into_iter()
            .filter(|prevout| {
                if let Some(prevtx) = txs_map.get(&prevout.txid) {
                    if let Some(out) = prevtx.output.get(prevout.vout as usize) {
                        txos.insert(prevout.clone(), out.clone());
                        // remove from the list of remaining `prevouts`
                        return false;
                    }
                }
                true
            })
            .collect();

        // Lookup remaining spent prevouts in mempool & on-chain
        // Fails if any are missing.
        txos.extend(self.lookup_txos(remain_prevouts)?);

        if !txs_map.is_empty() {
            self.touched.advance_epoch();
        }

        // Add to txstore and indexes
        for (txid, tx) in txs_map {
            self.txstore.insert(txid, tx);
            let tx = self.txstore.get(&txid).expect("was just added");

            let prevouts = extract_tx_prevouts(&tx, &txos, false);
            let txid_bytes = full_hash(&txid[..]);
            let mut tx_scripthashes = Vec::with_capacity(tx.input.len() + tx.output.len()); // best-effort capacity hint

            // Get feeinfo for caching and recent tx overview
            let feeinfo = TxFeeInfo::new(&tx, &prevouts, self.config.network_type);

            // recent is an ArrayDeque that automatically evicts the oldest elements
            self.recent.push_front(TxOverview {
                txid,
                fee: feeinfo.fee,
                vsize: feeinfo.vsize,
                #[cfg(not(feature = "liquid"))]
                value: prevouts
                    .values()
                    .map(|prevout| prevout.value.to_sat())
                    .sum(),
                #[cfg(feature = "liquid")]
                discount_vsize: tx.discount_vsize() as u64,
            });

            self.feeinfo.insert(txid, feeinfo);

            // An iterator over (ScriptHash, TxHistoryInfo)
            let spending = prevouts.into_iter().map(|(input_index, prevout)| {
                let txi = tx.input.get(input_index as usize).unwrap();
                (
                    compute_script_hash(&prevout.script_pubkey),
                    TxHistoryInfo::Spending(SpendingInfo {
                        txid: txid_bytes,
                        vin: input_index,
                        prev_txid: full_hash(&txi.previous_output.txid[..]),
                        prev_vout: txi.previous_output.vout,
                        value: prevout.value.amount_value(),
                    }),
                )
            });

            let config = &self.config;

            // An iterator over (ScriptHash, TxHistoryInfo)
            let funding = tx
                .output
                .iter()
                .enumerate()
                .filter(|(_, txo)| is_spendable(txo) || config.index_unspendables)
                .map(|(index, txo)| {
                    (
                        compute_script_hash(&txo.script_pubkey),
                        TxHistoryInfo::Funding(FundingInfo {
                            txid: txid_bytes,
                            vout: index as u32,
                            value: txo.value.amount_value(),
                        }),
                    )
                });

            // Index funding/spending history entries and spend edges
            for (scripthash, entry) in funding.chain(spending) {
                tx_scripthashes.push(scripthash);
                self.history
                    .entry(scripthash)
                    .or_insert_with(Vec::new)
                    .push(entry);
            }
            tx_scripthashes.sort_unstable();
            tx_scripthashes.dedup();
            for sh in &tx_scripthashes {
                self.touched.record(*sh);
            }
            self.tx_scripthashes.insert(txid, tx_scripthashes);
            for (i, txi) in tx.input.iter().enumerate() {
                self.edges.insert(txi.previous_output, (txid, i as u32));
            }

            // Index issued assets & native asset pegins/pegouts/burns
            #[cfg(feature = "liquid")]
            asset::index_mempool_tx_assets(
                &tx,
                self.config.network_type,
                self.config.parent_network,
                &mut self.asset_history,
                &mut self.asset_issuance,
            );
        }

        Ok(())
    }

    /// Look up a local mempool output without chain or daemon IO.
    pub(crate) fn lookup_txo(&self, outpoint: &OutPoint) -> Option<TxOut> {
        self.txstore
            .get(&outpoint.txid)
            .and_then(|tx| tx.output.get(outpoint.vout as usize).cloned())
    }

    #[trace]
    pub fn lookup_txos(&self, outpoints: BTreeSet<OutPoint>) -> Result<HashMap<OutPoint, TxOut>> {
        let _timer = self
            .latency
            .with_label_values(&["lookup_txos"])
            .start_timer();

        // Get the txos available in the mempool, skipping over (and collecting) missing ones
        let (mut txos, remain_outpoints): (HashMap<_, _>, _) =
            outpoints
                .into_iter()
                .partition_map(|outpoint| match self.lookup_txo(&outpoint) {
                    Some(txout) => Either::Left((outpoint, txout)),
                    None => Either::Right(outpoint),
                });

        // Get the remaining txos from the chain (fails if any are missing)
        txos.extend(self.chain.lookup_txos(remain_outpoints)?);

        Ok(txos)
    }

    /// Remove the transactions whose prevouts cannot be found in the batch, the mempool or the
    /// chain, along with their in-batch descendants, returning the removed txids.
    fn drop_unresolvable(&self, txs_map: &mut HashMap<Txid, Transaction>) -> Vec<Txid> {
        let mut dropped: HashSet<Txid> = txs_map
            .iter()
            .filter(|(_, tx)| {
                let external: BTreeSet<OutPoint> = get_prev_outpoints(std::iter::once(*tx))
                    .into_iter()
                    .filter(|prevout| match txs_map.get(&prevout.txid) {
                        Some(parent) => parent.output.get(prevout.vout as usize).is_none(),
                        None => true,
                    })
                    .collect();
                self.lookup_txos(external).is_err()
            })
            .map(|(txid, _)| *txid)
            .collect();

        let mut frontier = dropped.clone();
        while !frontier.is_empty() {
            frontier = txs_map
                .iter()
                .filter(|(txid, tx)| {
                    !dropped.contains(*txid)
                        && tx
                            .input
                            .iter()
                            .any(|txin| frontier.contains(&txin.previous_output.txid))
                })
                .map(|(txid, _)| *txid)
                .collect();
            dropped.extend(frontier.iter().copied());
        }

        txs_map.retain(|txid, _| !dropped.contains(txid));
        dropped.into_iter().collect()
    }

    /// Current touched-epoch; bumped on every non-empty mempool add/removal batch.
    pub fn touched_epoch(&self) -> u64 {
        self.touched.epoch()
    }

    /// Whether a connection whose last tick snapshotted `since` can check its
    /// subscriptions via `is_touched_since` without missing mutations (i.e. `since`
    /// does not predate the pruning floor).
    pub fn can_delta_from(&self, since: u64) -> bool {
        self.touched.can_delta_from(since)
    }

    /// Whether `scripthash` was touched strictly after `since`.
    /// Callers must verify `can_delta_from(since)` first.
    pub fn is_touched_since(&self, scripthash: &FullHash, since: u64) -> bool {
        self.touched.is_touched_since(scripthash, since)
    }

    #[trace]
    fn remove(&mut self, to_remove: HashSet<&Txid>) {
        self.delta
            .with_label_values(&["remove"])
            .observe(to_remove.len() as f64);
        let _timer = self.latency.with_label_values(&["remove"]).start_timer();

        if !to_remove.is_empty() {
            self.touched.advance_epoch();
        }

        for txid in &to_remove {
            let tx = self
                .txstore
                .remove(*txid)
                .unwrap_or_else(|| panic!("missing mempool tx {}", txid));

            self.feeinfo.remove(*txid).unwrap_or_else(|| {
                panic!("missing mempool tx feeinfo {}", txid);
            });

            let scripthashes = self
                .tx_scripthashes
                .remove(*txid)
                .unwrap_or_else(|| panic!("missing tx_scripthashes for {}", txid));
            for sh in &scripthashes {
                self.touched.record(*sh);
            }
            // If a removed (e.g. confirmed) parent has unconfirmed children still
            // in the mempool, their Electrum height can change from -1 to 0 even
            // when their scripthashes are disjoint from the parent's. Mark those
            // children's scripthashes touched so delta ticks never miss the update.
            for vout in 0..tx.output.len() {
                let outpoint = OutPoint {
                    txid: **txid,
                    vout: vout as u32,
                };
                if let Some((child_txid, _)) = self.edges.get(&outpoint) {
                    if !to_remove.contains(child_txid) {
                        if let Some(child_scripthashes) = self.tx_scripthashes.get(child_txid) {
                            for sh in child_scripthashes {
                                self.touched.record(*sh);
                            }
                        }
                    }
                }
            }
            prune_history_entries(&mut self.history, &scripthashes, txid);

            for txin in tx.input {
                // Don't assert here: conflicting (RBF) spends can transiently
                // coexist in the local view. update() itself is safe (evictions
                // are applied before additions, diffed against one consistent
                // bitcoind snapshot), but Query::broadcast_raw()/submit_package()
                // inject transactions via ensure_tx(s) outside the sync loop -
                // broadcasting a replacement while the original is still indexed
                // makes the later add() clobber the original's `edges` entry.
                // Evicting the original then finds its entry gone or foreign.
                // Recoverable bookkeeping noise, not a reason to crash.
                match self.edges.entry(txin.previous_output) {
                    Entry::Occupied(entry) if entry.get().0 == **txid => {
                        entry.remove();
                    }
                    Entry::Occupied(entry) => {
                        warn!(
                            "mempool edge for outpoint {}:{} owned by conflicting tx {} (evicting {})",
                            txin.previous_output.txid,
                            txin.previous_output.vout,
                            entry.get().0,
                            txid
                        );
                    }
                    Entry::Vacant(_) => {
                        warn!(
                            "mempool edge for outpoint {}:{} already gone (evicting {})",
                            txin.previous_output.txid, txin.previous_output.vout, txid
                        );
                    }
                }
            }
        }

        #[cfg(feature = "liquid")]
        asset::remove_mempool_tx_assets(
            &to_remove,
            &mut self.asset_history,
            &mut self.asset_issuance,
        );
    }

    #[cfg(feature = "liquid")]
    #[trace]
    pub fn asset_history(&self, asset_id: &AssetId, limit: usize) -> Vec<Transaction> {
        let _timer = self
            .latency
            .with_label_values(&["asset_history"])
            .start_timer();
        self.asset_history
            .get(asset_id)
            .map_or_else(|| vec![], |entries| self._history(entries, limit))
    }

    /// Sync our local view of the mempool with the bitcoind Daemon RPC.
    #[trace]
    pub fn update(
        mempool: &Arc<RwLock<Mempool>>,
        daemon: &Daemon,
        tip: &BlockHash,
    ) -> Result<MempoolSyncStatus> {
        let (_timer, count) = {
            let mempool = mempool.read().unwrap();
            let timer = mempool.latency.with_label_values(&["update"]).start_timer();
            (timer, mempool.count.clone())
        };

        // Get bitcoind's current list of mempool txids
        let bitcoind_txids = daemon
            .getmempooltxids()
            .chain_err(|| "failed to update mempool from daemon")?;

        // Get the list of mempool txids in the local mempool view
        let indexed_txids = mempool.read().unwrap().txids_set();

        // Remove evicted mempool transactions from the local mempool view
        let evicted_txids = indexed_txids
            .difference(&bitcoind_txids)
            .collect::<HashSet<_>>();
        if !evicted_txids.is_empty() {
            mempool.write().unwrap().remove(evicted_txids);
        } // avoids acquiring a lock when there are no evictions

        // Find transactions available in bitcoind's mempool but not indexed locally
        let new_txids = bitcoind_txids
            .difference(&indexed_txids)
            .collect::<Vec<_>>();

        debug!(
            "mempool with total {} txs, {} indexed locally, {} to fetch",
            bitcoind_txids.len(),
            indexed_txids.len(),
            new_txids.len()
        );
        count
            .with_label_values(&["all_txs"])
            .set(bitcoind_txids.len() as f64);
        count
            .with_label_values(&["indexed_txs"])
            .set(indexed_txids.len() as f64);
        count
            .with_label_values(&["missing_txs"])
            .set(new_txids.len() as f64);

        if new_txids.is_empty() {
            return Ok(MempoolSyncStatus::Synced);
        }

        // Fetch missing transactions from bitcoind
        let mut fetched_txs = daemon.gettransactions_available(&new_txids)?;

        // Abort if the chain tip moved while fetching transactions
        if daemon.getbestblockhash()? != *tip {
            warn!("chain tip moved while updating mempool");
            return Ok(MempoolSyncStatus::TipMoved);
        }

        // Find which transactions were requested but are no longer available in bitcoind's mempool,
        // typically due to Replace-By-Fee (or mempool eviction for some other reason) taking place
        // between querying for the mempool txids and querying for the transactions themselves.
        let mut replaced_txids: HashSet<_> = new_txids
            .into_iter()
            .filter(|txid| !fetched_txs.contains_key(*txid))
            .cloned()
            .collect();

        if replaced_txids.is_empty() {
            trace!("fetched complete mempool snapshot");
        } else {
            warn!(
                "could not to fetch {} replaced/evicted mempool transactions: {:?}",
                replaced_txids.len(),
                replaced_txids.iter().take(10).collect::<Vec<_>>()
            );
        }

        // If we were unable to get a complete consistent snapshot of the bitcoind mempool,
        // detect and remove any transactions that spend from the missing (replaced) transactions
        // or any of their descendants. This is necessary because it could be possible to fetch the
        // child tx successfully before the parent is replaced, but miss the replaced parent tx.
        while !replaced_txids.is_empty() {
            let mut descendants_txids = HashSet::new();
            fetched_txs.retain(|txid, tx| {
                let parent_was_replaced = tx
                    .input
                    .iter()
                    .any(|txin| replaced_txids.contains(&txin.previous_output.txid));
                if parent_was_replaced {
                    descendants_txids.insert(*txid);
                }
                !parent_was_replaced
            });
            trace!(
                "detected {} replaced mempool descendants",
                descendants_txids.len()
            );
            replaced_txids = descendants_txids;
        }

        // Add fetched transactions to our view of the mempool
        trace!("indexing {} new mempool transactions", fetched_txs.len());
        let mut status = MempoolSyncStatus::Synced;
        if !fetched_txs.is_empty() {
            let fetched_txs_len = fetched_txs.len();
            let mut mempool = mempool.write().unwrap();

            // Query::broadcast_raw()/submit_package() may have indexed some of these via
            // ensure_tx(s) since the snapshot above; adding them twice would duplicate
            // their history and recent entries.
            fetched_txs.retain(|txid, _| mempool.txstore.get(txid).is_none());
            if !fetched_txs.is_empty() {
                if let Err(e) = mempool.add(fetched_txs.clone()) {
                    let unresolvable = mempool.drop_unresolvable(&mut fetched_txs);
                    warn!(
                        "failed adding {} fetched txs, skipping {} with unresolvable prevouts until next cycle: {}",
                        fetched_txs_len,
                        unresolvable.len(),
                        e.display_chain()
                    );
                    mempool.sync_failed_to_index.inc();
                    if unresolvable.is_empty() || mempool.add(fetched_txs).is_err() {
                        return Ok(MempoolSyncStatus::FailedToIndex);
                    }
                    status = MempoolSyncStatus::FailedToIndex;
                }
            }

            count
                .with_label_values(&["txs"])
                .set(mempool.txstore.len() as f64);

            // Update cached backlog stats (if expired)
            if mempool.backlog_stats.1.elapsed() > Duration::from_secs(BACKLOG_STATS_TTL) {
                mempool.update_backlog_stats();
            }
        }

        trace!("mempool update finished status={:?}", status);

        Ok(status)
    }
}

fn prune_history_entries(
    history: &mut HashMap<FullHash, Vec<TxHistoryInfo>>,
    scripthashes: &[FullHash],
    txid: &Txid,
) {
    for scripthash in scripthashes {
        let entries = history
            .get_mut(scripthash)
            .unwrap_or_else(|| panic!("missing history bucket for {:?}", scripthash));

        let before = entries.len();
        entries.retain(|entry| entry.get_txid() != *txid);
        let removed = before - entries.len();
        assert!(
            removed > 0,
            "tx {} not found in history bucket {:?}",
            txid,
            scripthash
        );

        if entries.is_empty() {
            history.remove(scripthash);
        }
    }
}

#[derive(Serialize)]
pub struct BacklogStats {
    pub count: u32,
    pub vsize: u64,     // in virtual bytes (= weight/4)
    pub total_fee: u64, // in satoshis
    pub fee_histogram: Vec<(f64, u64)>,
}

impl BacklogStats {
    fn default() -> Self {
        BacklogStats {
            count: 0,
            vsize: 0,
            total_fee: 0,
            fee_histogram: vec![(0.0, 0)],
        }
    }

    #[trace]
    fn from_feeinfo_slice(fees: &[&TxFeeInfo]) -> Self {
        let (count, vsize, total_fee) =
            fees.iter().fold((0, 0, 0), |(count, vsize, fee), feeinfo| {
                (count + 1, vsize + feeinfo.vsize, fee + feeinfo.fee)
            });

        BacklogStats {
            count,
            vsize,
            total_fee,
            fee_histogram: make_fee_histogram(fees.iter().copied().collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(id: u64) -> FullHash {
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&id.to_le_bytes());
        h
    }

    #[test]
    fn touched_tracker_basic_and_epoch_filtering() {
        let mut tracker = TouchedTracker::new(100, 10);
        assert_eq!(tracker.epoch(), 0);
        assert!(tracker.can_delta_from(0));
        assert!(!tracker.is_touched_since(&hash(1), 0));

        tracker.advance_epoch();
        tracker.record(hash(1));
        assert_eq!(tracker.epoch(), 1);
        assert!(tracker.is_touched_since(&hash(1), 0));
        assert!(!tracker.is_touched_since(&hash(1), 1));
        assert!(!tracker.is_touched_since(&hash(2), 0));

        tracker.advance_epoch();
        tracker.record(hash(2));
        assert!(tracker.is_touched_since(&hash(1), 0));
        assert!(!tracker.is_touched_since(&hash(1), 1));
        assert!(tracker.is_touched_since(&hash(2), 1));
    }

    #[test]
    fn touched_tracker_age_pruning_preserves_recent_entries() {
        let mut tracker = TouchedTracker::new(4, 5);
        // 3 old entries at epochs 1..=3
        for i in 1..=3 {
            tracker.advance_epoch();
            tracker.record(hash(i));
        }
        // 1 recent entry at epoch 10
        for _ in 4..=10 {
            tracker.advance_epoch();
        }
        tracker.record(hash(10));
        assert_eq!(tracker.entries.len(), 4);

        // At epoch 11, inserting a 5th entry hits max_entries=4.
        // age_floor = 11 - 5 = 6 drops epochs 1..=3 (3 entries), leaving 1 <= 3 (75% of 4).
        tracker.advance_epoch();
        tracker.record(hash(11));

        assert_eq!(tracker.floor, 6);
        assert_eq!(tracker.entries.len(), 2);
        assert!(!tracker.can_delta_from(5));
        assert!(tracker.can_delta_from(6));
        assert!(tracker.is_touched_since(&hash(10), 6));
        assert!(tracker.is_touched_since(&hash(11), 10));
    }

    #[test]
    fn touched_tracker_hard_cap_clears_young_burst_and_recovers() {
        let mut tracker = TouchedTracker::new(4, 100);
        // Fill map with 4 entries all within the epoch window
        tracker.advance_epoch();
        for i in 1..=4 {
            tracker.record(hash(i));
        }
        assert_eq!(tracker.entries.len(), 4);

        // Updating an existing entry at capacity must not trigger eviction
        tracker.advance_epoch();
        tracker.record(hash(1));
        assert_eq!(tracker.entries.len(), 4);
        assert_eq!(tracker.floor, 0);

        // Inserting a brand-new entry at capacity cannot be satisfied by age pruning:
        // hard cap clears the map and bumps floor == epoch so no repeated retain runs.
        tracker.advance_epoch(); // epoch = 3
        tracker.record(hash(5));
        tracker.record(hash(6)); // skipped while floor == epoch
        assert_eq!(tracker.entries.len(), 0);
        assert_eq!(tracker.floor, 3);
        assert!(!tracker.can_delta_from(2));
        assert!(tracker.can_delta_from(3));

        // Next epoch resumes tracking cleanly from an empty map
        tracker.advance_epoch(); // epoch = 4
        tracker.record(hash(7));
        assert_eq!(tracker.entries.len(), 1);
        assert!(tracker.can_delta_from(3));
        assert!(tracker.is_touched_since(&hash(7), 3));
        assert!(!tracker.is_touched_since(&hash(1), 3));
    }
}
