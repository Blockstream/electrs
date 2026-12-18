use arraydeque::{ArrayDeque, Wrapping};
use bitcoin::hashes::Hash as _;
use error_chain::ChainedError;
use itertools::{Either, Itertools};

#[cfg(not(feature = "liquid"))]
use bitcoin::consensus::encode::serialize;
use electrs_macros::trace;
#[cfg(feature = "liquid")]
use elements::{encode::serialize, AssetId};

use std::collections::{hash_map::Entry, BTreeSet, HashMap, HashSet, VecDeque};
use std::iter::FromIterator;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::chain::{deserialize, BlockHash, Network, OutPoint, Transaction, TxIn, TxOut, Txid};
use crate::config::Config;
use crate::daemon::Daemon;
use crate::errors::*;
use crate::metrics::{
    Counter, CounterVec, GaugeVec, HistogramOpts, HistogramVec, MetricOpts, Metrics,
};
use crate::new_index::{
    compute_script_hash, schema::FullHash, ChainQuery, FundingInfo, GetAmountVal, ScriptStats,
    SpendingInfo, SpendingInput, TxHistoryInfo, Utxo,
};
use crate::util::fees::{make_fee_histogram, TxFeeInfo};
use crate::util::{
    extract_tx_prevouts, full_hash, get_prev_outpoints, has_prevout, is_spendable, Bytes,
};

#[cfg(feature = "liquid")]
use crate::elements::asset;

const RECENT_TXS_SIZE: usize = 10;
const BACKLOG_STATS_TTL: u64 = 10;
const SUBSCRIPTION_CHANGE_LIMIT: usize = 100_000;

#[derive(Default)]
struct SubscriptionChanges {
    cursor: u64,
    hashes: VecDeque<FullHash>,
    latest: HashMap<FullHash, u64>,
}

impl SubscriptionChanges {
    fn floor(&self) -> u64 {
        self.cursor - self.hashes.len() as u64
    }

    fn record(&mut self, hash: FullHash) {
        if self.hashes.len() == SUBSCRIPTION_CHANGE_LIMIT {
            let oldest_cursor = self.floor() + 1;
            let oldest = self.hashes.pop_front().unwrap();
            if self.latest.get(&oldest) == Some(&oldest_cursor) {
                self.latest.remove(&oldest);
            }
        }
        self.cursor += 1;
        self.hashes.push_back(hash);
        self.latest.insert(hash, self.cursor);
    }

    fn since(&self, cursor: u64) -> Option<SubscriptionDelta<'_>> {
        (self.floor()..=self.cursor)
            .contains(&cursor)
            .then_some(SubscriptionDelta {
                changes: self,
                cursor,
            })
    }
}

pub(crate) struct SubscriptionDelta<'a> {
    changes: &'a SubscriptionChanges,
    cursor: u64,
}

impl SubscriptionDelta<'_> {
    pub(crate) fn len(&self) -> usize {
        (self.changes.cursor - self.cursor) as usize
    }

    pub(crate) fn contains(&self, hash: &FullHash) -> bool {
        self.changes
            .latest
            .get(hash)
            .is_some_and(|&epoch| epoch > self.cursor)
    }

    pub(crate) fn hashes(&self) -> impl Iterator<Item = FullHash> + '_ {
        let start = self.changes.hashes.len() - self.len();
        self.changes
            .hashes
            .range(start..)
            .enumerate()
            .filter_map(move |(index, hash)| {
                let epoch = self.cursor + index as u64 + 1;
                (self.changes.latest.get(hash) == Some(&epoch)).then_some(*hash)
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MempoolSyncStatus {
    Synced,
    TipMoved,
    FailedToIndex,
}

/// The outcome of Mempool::fetch_snapshot().
pub enum SnapshotFetch {
    /// A diff to apply with Mempool::apply().
    Ready(MempoolSnapshot),
    /// Nothing to apply: the local view is already in sync, or the chain tip moved.
    Done(MempoolSyncStatus),
}

/// Transactions fetched from bitcoind that the local view is missing, taken at one point in
/// time. Evictions found by the same diff are applied by fetch_snapshot() itself.
pub struct MempoolSnapshot {
    /// Local transactions that bitcoind still had when the snapshot was taken. If one of them is
    /// gone from the local view at apply time, a local submission has replaced it since.
    retained: HashSet<Txid>,
    fetched: HashMap<Txid, Transaction>,
}

/// The outcome of indexing transactions accepted through electrs.
enum Submission {
    Indexed,
    /// The local view changed since the submission started; left to the next sync.
    MempoolChanged,
}

pub struct Mempool {
    chain: Arc<ChainQuery>,
    config: Arc<Config>,
    revision: u64,
    txstore: HashMap<Txid, Transaction>,
    feeinfo: HashMap<Txid, TxFeeInfo>,
    // Map txid -> scripthashes touched, to prune efficiently on eviction.
    tx_scripthashes: HashMap<Txid, Vec<FullHash>>,
    subscription_changes: SubscriptionChanges,
    // All (input parent, child) pairs, including conflicting spenders. An Electrum
    // status can change when a parent enters or leaves even if its child stays.
    parent_links: BTreeSet<(Txid, Txid)>,
    history: HashMap<FullHash, Vec<TxHistoryInfo>>, // ScriptHash -> {history_entries}
    edges: HashMap<OutPoint, (Txid, u32)>,          // OutPoint -> (spending_txid, spending_vin)
    // Parent-chain outpoint -> claiming txid. Peg-in inputs have no prevout on this chain, so
    // they are not in `edges`, but two claims of the same outpoint still conflict.
    #[cfg(feature = "liquid")]
    pegin_claims: HashMap<OutPoint, Txid>,
    recent: ArrayDeque<TxOverview, RECENT_TXS_SIZE, Wrapping>, // The N most recent txs to enter the mempool
    backlog_stats: (BacklogStats, Instant),

    // monitoring
    latency: HistogramVec,            // mempool requests latency
    delta: HistogramVec,              // # of added/removed txs
    count: GaugeVec,                  // current state of the mempool
    sync_failed_to_index: Counter,    // # of times a mempool sync failed to index fetched txs
    submissions_deferred: CounterVec, // # of accepted submissions left to the next sync, by reason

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
            revision: 0,
            txstore: HashMap::new(),
            feeinfo: HashMap::new(),
            tx_scripthashes: HashMap::new(),
            subscription_changes: SubscriptionChanges::default(),
            parent_links: BTreeSet::new(),
            history: HashMap::new(),
            edges: HashMap::new(),
            #[cfg(feature = "liquid")]
            pegin_claims: HashMap::new(),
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
            submissions_deferred: {
                let deferred = metrics.counter_vec(
                    MetricOpts::new(
                        "mempool_submissions_deferred",
                        "# of submissions (a package counts once) accepted by the daemon through \
                         electrs but not indexed locally until the next mempool sync, by reason \
                         (mempool_changed, failed)",
                    ),
                    &["reason"],
                );
                // Export both series at 0 so rate() sees them before the first deferral.
                for reason in ["mempool_changed", "failed"] {
                    deferred.with_label_values(&[reason]);
                }
                deferred
            },

            #[cfg(feature = "liquid")]
            asset_history: HashMap::new(),
            #[cfg(feature = "liquid")]
            asset_issuance: HashMap::new(),
        }
    }

    pub fn network(&self) -> Network {
        self.config.network_type
    }

    pub(crate) fn subscription_cursor(&self) -> u64 {
        self.subscription_changes.cursor
    }

    pub(crate) fn subscription_changes_since(&self, cursor: u64) -> Option<SubscriptionDelta<'_>> {
        self.subscription_changes.since(cursor)
    }

    fn record_child_changes(&mut self, parent: Txid) {
        for (_, child) in self
            .parent_links
            .range((parent, Txid::all_zeros())..)
            .take_while(|(p, _)| *p == parent)
        {
            for &hash in &self.tx_scripthashes[child] {
                self.subscription_changes.record(hash);
            }
        }
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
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
        let revision = mempool.read().unwrap_or_else(|e| e.into_inner()).revision();
        Self::ensure_txs_at(mempool, daemon, txids, known, revision)
    }

    /// Fetch missing transactions without the mempool lock and commit the complete
    /// submission only if the local view still matches the pre-submission revision.
    /// A submission that is not indexed is counted in `mempool_submissions_deferred`.
    pub(crate) fn ensure_txs_at(
        mempool: &RwLock<Mempool>,
        daemon: &Daemon,
        txids: &[Txid],
        known: HashMap<Txid, Transaction>,
        revision: u64,
    ) -> Result<()> {
        let deferred = mempool
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .submissions_deferred
            .clone();
        match Self::try_ensure_txs_at(mempool, daemon, txids, known, revision) {
            Ok(Submission::Indexed) => Ok(()),
            Ok(Submission::MempoolChanged) => {
                deferred.with_label_values(&["mempool_changed"]).inc();
                bail!("local mempool changed during submission")
            }
            Err(e) => {
                deferred.with_label_values(&["failed"]).inc();
                Err(e)
            }
        }
    }

    fn try_ensure_txs_at(
        mempool: &RwLock<Mempool>,
        daemon: &Daemon,
        txids: &[Txid],
        mut known: HashMap<Txid, Transaction>,
        revision: u64,
    ) -> Result<Submission> {
        let missing: Vec<Txid> = {
            let mempool = mempool.read().unwrap_or_else(|e| e.into_inner());
            let missing = txids
                .iter()
                .copied()
                .filter(|txid| !mempool.txstore.contains_key(txid))
                .collect::<Vec<_>>();
            if missing.is_empty() {
                return Ok(Submission::Indexed);
            }
            if mempool.revision() != revision {
                return Ok(Submission::MempoolChanged);
            }
            missing
        };

        let mut txs_map = HashMap::new();
        for txid in missing {
            let tx = match known.remove(&txid) {
                Some(tx) => tx,
                None => daemon
                    .getmempooltx(&txid)
                    .chain_err(|| format!("cannot fetch submitted mempool tx {}", txid))?,
            };
            txs_map.insert(txid, tx);
        }

        let mut mempool = mempool.write().unwrap_or_else(|e| e.into_inner());
        mempool.add_submitted(txs_map, revision)
    }

    fn add_submitted(
        &mut self,
        mut txs: HashMap<Txid, Transaction>,
        revision: u64,
    ) -> Result<Submission> {
        txs.retain(|txid, _| !self.txstore.contains_key(txid));
        if txs.is_empty() {
            return Ok(Submission::Indexed);
        }
        if self.revision() != revision {
            return Ok(Submission::MempoolChanged);
        }
        let evicted = self.conflicts_and_descendants(&txs);
        let prevouts = self.resolve_prevouts(&txs, &evicted)?;
        self.remove(evicted.iter().collect());
        self.add(txs, &prevouts);
        Ok(Submission::Indexed)
    }

    fn resolve_prevouts(
        &self,
        txs_map: &HashMap<Txid, Transaction>,
        evicted: &HashSet<Txid>,
    ) -> Result<HashMap<OutPoint, TxOut>> {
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
        txos.extend(self.lookup_surviving_txos(remain_prevouts, evicted)?);
        Ok(txos)
    }

    /// Insert a conflict-free batch with its prevouts already resolved. Callers hold
    /// the write lock and remove evicted transactions before calling this method.
    #[trace]
    fn add(&mut self, txs_map: HashMap<Txid, Transaction>, txos: &HashMap<OutPoint, TxOut>) {
        if txs_map.is_empty() {
            return;
        }
        self.delta
            .with_label_values(&["add"])
            .observe(txs_map.len() as f64);
        let _timer = self.latency.with_label_values(&["add"]).start_timer();

        // New children are recorded below. Also invalidate children already indexed
        // against a parent that was confirmed or absent from the local mempool.
        for &txid in txs_map.keys() {
            self.record_child_changes(txid);
        }

        // Add to txstore and indexes
        for (txid, tx) in txs_map {
            self.txstore.insert(txid, tx);
            let tx = self.txstore.get(&txid).expect("was just added");

            let prevouts = extract_tx_prevouts(tx, txos, false);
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
            for &hash in &tx_scripthashes {
                self.subscription_changes.record(hash);
            }
            self.tx_scripthashes.insert(txid, tx_scripthashes);
            for (i, txi) in tx.input.iter().enumerate() {
                self.parent_links.insert((txi.previous_output.txid, txid));
                if has_prevout(txi) {
                    self.edges.insert(txi.previous_output, (txid, i as u32));
                }
                #[cfg(feature = "liquid")]
                if txi.is_pegin {
                    self.pegin_claims.insert(txi.previous_output, txid);
                }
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

        self.revision += 1;
    }

    /// The indexed transactions that `txs` replace, with all their indexed descendants. Like the
    /// periodic sync, this trusts the daemon's batch: transactions accepted together never
    /// conflict with each other.
    fn conflicts_and_descendants(&self, txs: &HashMap<Txid, Transaction>) -> HashSet<Txid> {
        let mut evicted = HashSet::new();
        for (txid, tx) in txs {
            for input in &tx.input {
                if let Some(indexed) = self.indexed_spender(input) {
                    if indexed != *txid {
                        evicted.insert(indexed);
                    }
                }
            }
        }
        let mut pending: Vec<_> = evicted.iter().copied().collect();
        while let Some(txid) = pending.pop() {
            let Some(tx) = self.txstore.get(&txid) else {
                continue;
            };
            for vout in 0..tx.output.len() {
                let outpoint = OutPoint {
                    txid,
                    vout: vout as u32,
                };
                if let Some(&(child, _)) = self.edges.get(&outpoint) {
                    if evicted.insert(child) {
                        pending.push(child);
                    }
                }
            }
        }
        evicted
    }

    /// The indexed transaction that spends the same outpoint as `txin`, if any. Peg-in inputs
    /// claim a parent-chain outpoint, so they are looked up in `pegin_claims`, not `edges`.
    fn indexed_spender(&self, txin: &TxIn) -> Option<Txid> {
        #[cfg(feature = "liquid")]
        if txin.is_pegin {
            return self.pegin_claims.get(&txin.previous_output).copied();
        }
        if has_prevout(txin) {
            self.edges.get(&txin.previous_output).map(|(txid, _)| *txid)
        } else {
            None
        }
    }

    /// Look up a local mempool output without chain or daemon IO.
    pub(crate) fn lookup_txo(&self, outpoint: &OutPoint) -> Option<TxOut> {
        self.txstore
            .get(&outpoint.txid)
            .and_then(|tx| tx.output.get(outpoint.vout as usize).cloned())
    }

    #[trace]
    pub fn lookup_txos(&self, outpoints: BTreeSet<OutPoint>) -> Result<HashMap<OutPoint, TxOut>> {
        self.lookup_surviving_txos(outpoints, &HashSet::new())
    }

    fn lookup_surviving_txos(
        &self,
        outpoints: BTreeSet<OutPoint>,
        evicted: &HashSet<Txid>,
    ) -> Result<HashMap<OutPoint, TxOut>> {
        let _timer = self
            .latency
            .with_label_values(&["lookup_txos"])
            .start_timer();

        // Get the txos available in the mempool, skipping over (and collecting) missing ones
        let (mut txos, remain_outpoints): (HashMap<_, _>, _) =
            outpoints.into_iter().partition_map(|outpoint| {
                match (!evicted.contains(&outpoint.txid))
                    .then(|| self.lookup_txo(&outpoint))
                    .flatten()
                {
                    Some(txout) => Either::Left((outpoint, txout)),
                    None => Either::Right(outpoint),
                }
            });

        // Get the remaining txos from the chain (fails if any are missing)
        txos.extend(self.chain.lookup_txos(remain_outpoints)?);

        Ok(txos)
    }

    /// Remove the transactions whose prevouts cannot be found in the batch, the mempool or the
    /// chain, along with their in-batch descendants, returning the removed txids.
    fn drop_unresolvable(
        &self,
        txs_map: &mut HashMap<Txid, Transaction>,
        evicted: &HashSet<Txid>,
    ) -> Vec<Txid> {
        let dropped: HashSet<Txid> = txs_map
            .iter()
            .filter(|(_, tx)| {
                let external: BTreeSet<OutPoint> = get_prev_outpoints(std::iter::once(*tx))
                    .into_iter()
                    .filter(|prevout| match txs_map.get(&prevout.txid) {
                        Some(parent) => parent.output.get(prevout.vout as usize).is_none(),
                        None => true,
                    })
                    .collect();
                self.lookup_surviving_txos(external, evicted).is_err()
            })
            .map(|(txid, _)| *txid)
            .collect();
        drop_with_batch_descendants(txs_map, dropped)
    }

    #[trace]
    fn remove(&mut self, to_remove: HashSet<&Txid>) {
        if to_remove.is_empty() {
            return;
        }
        self.delta
            .with_label_values(&["remove"])
            .observe(to_remove.len() as f64);
        let _timer = self.latency.with_label_values(&["remove"]).start_timer();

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
            for &hash in &scripthashes {
                self.subscription_changes.record(hash);
            }
            prune_history_entries(&mut self.history, &scripthashes, txid);

            for txin in &tx.input {
                self.parent_links
                    .remove(&(txin.previous_output.txid, **txid));
            }
            for txin in tx.input.iter().filter(|input| has_prevout(input)) {
                // Preserve ownership checks in case local edge bookkeeping is incomplete.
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
            #[cfg(feature = "liquid")]
            for txin in tx.input.iter().filter(|input| input.is_pegin) {
                if let Entry::Occupied(entry) = self.pegin_claims.entry(txin.previous_output) {
                    if entry.get() == *txid {
                        entry.remove();
                    }
                }
            }
        }
        // Children removed in this batch were already recorded. The remaining
        // links identify children whose unconfirmed-parent status may change.
        for txid in &to_remove {
            self.record_child_changes(**txid);
        }

        #[cfg(feature = "liquid")]
        asset::remove_mempool_tx_assets(
            &to_remove,
            &mut self.asset_history,
            &mut self.asset_issuance,
        );
        self.revision += 1;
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
        let _timer = {
            let mempool = mempool.read().unwrap();
            mempool.latency.with_label_values(&["update"]).start_timer()
        };
        Ok(match Self::fetch_snapshot(mempool, daemon, tip)? {
            SnapshotFetch::Ready(snapshot) => Self::apply(mempool, snapshot),
            SnapshotFetch::Done(MempoolSyncStatus::Synced) => {
                Self::refresh_expired_backlog_stats(mempool);
                MempoolSyncStatus::Synced
            }
            SnapshotFetch::Done(status) => status,
        })
    }

    /// A change indexed while the backlog stats were still fresh is not reflected in them, and
    /// later syncs that find nothing to change never reach apply(). Refresh expired stats on
    /// those syncs too, so the stats are refreshed on the first sync after the TTL expires. The
    /// write lock is only taken when the stats have expired.
    fn refresh_expired_backlog_stats(mempool: &RwLock<Mempool>) {
        if !mempool.read().unwrap().backlog_stats_expired() {
            return;
        }
        let mut mempool = mempool.write().unwrap();
        if mempool.backlog_stats_expired() {
            mempool.update_backlog_stats();
        }
    }

    fn backlog_stats_expired(&self) -> bool {
        self.backlog_stats.1.elapsed() > Duration::from_secs(BACKLOG_STATS_TTL)
    }

    /// Diff bitcoind's mempool against the local view and fetch the missing transactions, without
    /// holding the mempool lock across daemon RPCs. The result is applied with apply(); update()
    /// does both. They are separate so tests can interleave local submissions between them.
    pub fn fetch_snapshot(
        mempool: &RwLock<Mempool>,
        daemon: &Daemon,
        tip: &BlockHash,
    ) -> Result<SnapshotFetch> {
        // Capture the local view before the daemon snapshot. Transactions indexed locally after
        // this point (by broadcast_raw()/submit_package()) are never in `evicted_txids`, and
        // apply_snapshot() revalidates the fetched ones against the state current at apply time.
        //
        // This leaves a window until the next sync: if a transaction L is submitted during
        // getmempooltxids() and F replaces it in bitcoind (not through electrs) before the
        // snapshot is taken, L is not evicted and F is deferred as conflicting with L. It cannot
        // be told apart from L being submitted after the snapshot, which must not be evicted.
        // Retaking the snapshot whenever the revision moved would not help: on a busy node it
        // moves during almost every call.
        let (count, indexed_txids) = {
            let mempool = mempool.read().unwrap();
            (mempool.count.clone(), mempool.txids_set())
        };

        let bitcoind_txids = daemon
            .getmempooltxids()
            .chain_err(|| "failed to update mempool from daemon")?;

        let evicted_txids = indexed_txids
            .difference(&bitcoind_txids)
            .copied()
            .collect::<HashSet<_>>();

        // Evict before fetching, so transactions that left bitcoind's mempool (for example
        // because they confirmed) do not stay in the local view while the fetch runs, or past a
        // fetch that ends with TipMoved.
        if !evicted_txids.is_empty() {
            mempool.write().unwrap().remove_evicted(&evicted_txids);
        }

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
            return Ok(SnapshotFetch::Done(MempoolSyncStatus::Synced));
        }
        let mut fetched_txs = daemon.gettransactions_available(&new_txids)?;
        if daemon.getbestblockhash()? != *tip {
            warn!("chain tip moved while updating mempool");
            return Ok(SnapshotFetch::Done(MempoolSyncStatus::TipMoved));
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
                    .filter(|input| has_prevout(input))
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

        let mut retained = indexed_txids;
        retained.retain(|txid| !evicted_txids.contains(txid));
        Ok(SnapshotFetch::Ready(MempoolSnapshot {
            retained,
            fetched: fetched_txs,
        }))
    }

    /// Apply a snapshot from fetch_snapshot() under the write lock.
    pub fn apply(mempool: &RwLock<Mempool>, snapshot: MempoolSnapshot) -> MempoolSyncStatus {
        let mut mempool = mempool.write().unwrap();
        mempool.apply_snapshot(snapshot.retained, snapshot.fetched)
    }

    /// Remove transactions that left bitcoind's mempool. A local submission may already have
    /// evicted some of them since they were listed, so only those still indexed are removed.
    fn remove_evicted(&mut self, evicted: &HashSet<Txid>) {
        let still_indexed = evicted
            .iter()
            .filter(|txid| self.txstore.contains_key(*txid))
            .collect();
        self.remove(still_indexed);
    }

    /// Apply one daemon snapshot under the write lock. Local submissions may have changed the
    /// view since the snapshot was taken, and they are newer than it, so they win. Fetched
    /// transactions are deferred to the next cycle, along with their in-batch descendants, when
    /// they conflict with an indexed spend, or when they spend a transaction that was indexed
    /// and still in bitcoind's mempool at snapshot time but has been replaced locally since.
    /// All lookups happen before any index is mutated.
    fn apply_snapshot(
        &mut self,
        retained: HashSet<Txid>,
        mut fetched: HashMap<Txid, Transaction>,
    ) -> MempoolSyncStatus {
        fetched.retain(|txid, _| !self.txstore.contains_key(txid));

        let stale: HashSet<Txid> = fetched
            .iter()
            .filter(|(_, tx)| {
                tx.input.iter().any(|txin| {
                    self.indexed_spender(txin).is_some()
                        || (has_prevout(txin) && {
                            let parent = &txin.previous_output.txid;
                            retained.contains(parent)
                                && !self.txstore.contains_key(parent)
                                && !fetched.contains_key(parent)
                        })
                })
            })
            .map(|(txid, _)| *txid)
            .collect();
        if !stale.is_empty() {
            let deferred = drop_with_batch_descendants(&mut fetched, stale);
            debug!(
                "deferring {} fetched txs that conflict with newer local transactions",
                deferred.len()
            );
        }

        let no_evictions = HashSet::new();
        let mut status = MempoolSyncStatus::Synced;
        let prevouts = match self.resolve_prevouts(&fetched, &no_evictions) {
            Ok(prevouts) => Some(prevouts),
            Err(err) => {
                let fetched_count = fetched.len();
                let dropped = self.drop_unresolvable(&mut fetched, &no_evictions);
                warn!(
                    "failed adding {} fetched txs, skipping {} with unresolvable prevouts until next cycle: {}",
                    fetched_count,
                    dropped.len(),
                    err.display_chain()
                );
                self.sync_failed_to_index.inc();
                status = MempoolSyncStatus::FailedToIndex;
                if dropped.is_empty() {
                    None
                } else {
                    self.resolve_prevouts(&fetched, &no_evictions).ok()
                }
            }
        };
        if let Some(prevouts) = prevouts {
            self.add(fetched, &prevouts);
        }
        self.count
            .with_label_values(&["txs"])
            .set(self.txstore.len() as f64);
        if self.backlog_stats_expired() {
            self.update_backlog_stats();
        }
        trace!("mempool update finished status={:?}", status);
        status
    }
}

/// Remove `roots` and every transaction in `txs_map` that descends from them, returning the
/// removed txids.
fn drop_with_batch_descendants(
    txs_map: &mut HashMap<Txid, Transaction>,
    roots: HashSet<Txid>,
) -> Vec<Txid> {
    let mut dropped = roots;
    let mut frontier = dropped.clone();
    while !frontier.is_empty() {
        frontier = txs_map
            .iter()
            .filter(|(txid, tx)| {
                !dropped.contains(*txid)
                    && tx
                        .input
                        .iter()
                        .filter(|input| has_prevout(input))
                        .any(|txin| frontier.contains(&txin.previous_output.txid))
            })
            .map(|(txid, _)| *txid)
            .collect();
        dropped.extend(frontier.iter().copied());
    }
    txs_map.retain(|txid, _| !dropped.contains(txid));
    dropped.into_iter().collect()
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
mod subscription_tests {
    use super::{SubscriptionChanges, SUBSCRIPTION_CHANGE_LIMIT};

    #[test]
    fn changes_after_a_snapshot_are_reported_once_per_script() {
        let mut changes = SubscriptionChanges::default();
        let first = [1; 32];
        let second = [2; 32];
        changes.record(first);
        let snapshot = changes.cursor;
        changes.record(second);
        changes.record(first);
        changes.record(first);

        let delta = changes.since(snapshot).unwrap();
        assert_eq!(delta.len(), 3);
        assert_eq!(delta.hashes().collect::<Vec<_>>(), vec![second, first]);
        assert!(delta.contains(&first));
        assert!(!delta.contains(&[3; 32]));
        assert!(changes
            .since(changes.cursor)
            .unwrap()
            .hashes()
            .next()
            .is_none());
    }

    #[test]
    fn changes_are_bounded_and_a_stale_cursor_requires_a_full_scan() {
        let mut changes = SubscriptionChanges::default();
        let repeated = [1; 32];
        let expired = [2; 32];
        let other = [3; 32];
        changes.record(repeated);
        changes.record(expired);
        changes.record(repeated);
        for _ in 1..SUBSCRIPTION_CHANGE_LIMIT {
            changes.record(other);
        }

        assert_eq!(changes.hashes.len(), SUBSCRIPTION_CHANGE_LIMIT);
        assert_eq!(changes.latest.len(), 2);
        assert!(changes.since(1).is_none());
        assert!(changes.since(changes.cursor + 1).is_none());
        let delta = changes.since(2).unwrap();
        assert!(!delta.contains(&expired));
        assert_eq!(delta.hashes().collect::<Vec<_>>(), vec![repeated, other]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_common as common;
    #[cfg(feature = "liquid")]
    use elementsd::bitcoincore_rpc::RpcApi;
    use serde_json::json;

    /// A submission whose local view changed after its revision was captured is not indexed, is
    /// counted as deferred, and indexes normally once retried at the current revision.
    #[test]
    fn test_stale_submission_is_deferred_and_counted() -> common::Result<()> {
        let tester = common::TestRunner::new()?;
        let addr = tester.newaddress()?;
        let txid: String = tester
            .node_client()
            .call("sendtoaddress", &[addr.to_string().into(), json!(1.0)])?;
        let txid: Txid = txid.parse().unwrap();
        let mempool = tester.mempool();

        let revision = mempool.read().unwrap().revision();
        // An unrelated local write between the capture and the commit.
        mempool.write().unwrap().revision += 1;
        let err =
            Mempool::ensure_txs_at(mempool, tester.daemon(), &[txid], HashMap::new(), revision)
                .unwrap_err();
        assert!(
            err.to_string().contains("changed during submission"),
            "{}",
            err
        );
        {
            let mempool = mempool.read().unwrap();
            assert!(mempool.lookup_txn(&txid).is_none());
            let deferred = |reason| {
                mempool
                    .submissions_deferred
                    .with_label_values(&[reason])
                    .get()
            };
            assert_eq!(deferred("mempool_changed"), 1);
            assert_eq!(deferred("failed"), 0);
        }

        let revision = mempool.read().unwrap().revision();
        Mempool::ensure_txs_at(mempool, tester.daemon(), &[txid], HashMap::new(), revision)?;
        assert!(mempool.read().unwrap().lookup_txn(&txid).is_some());
        Ok(())
    }

    /// The revision check under the write lock rejects a submission whose local view changed
    /// after the missing transactions were fetched, which the check before the fetch cannot see.
    #[test]
    fn test_add_submitted_rejects_stale_revision() -> common::Result<()> {
        let tester = common::TestRunner::new()?;
        let addr = tester.newaddress()?;
        let txid: String = tester
            .node_client()
            .call("sendtoaddress", &[addr.to_string().into(), json!(1.0)])?;
        let txid: Txid = txid.parse().unwrap();
        let tx = tester.daemon().getmempooltx(&txid)?;
        let mut mempool = tester.mempool().write().unwrap();

        let revision = mempool.revision();
        mempool.revision += 1;
        let result = mempool.add_submitted(HashMap::from([(txid, tx.clone())]), revision);
        assert!(matches!(result, Ok(Submission::MempoolChanged)));
        assert!(mempool.lookup_txn(&txid).is_none());

        let revision = mempool.revision();
        let result = mempool.add_submitted(HashMap::from([(txid, tx)]), revision);
        assert!(matches!(result, Ok(Submission::Indexed)));
        assert!(mempool.lookup_txn(&txid).is_some());
        Ok(())
    }

    /// Two peg-ins that claim the same parent-chain outpoint conflict, though peg-in inputs are
    /// not tracked in `edges`.
    #[cfg(feature = "liquid")]
    #[test]
    fn test_pegin_claims_conflict() -> common::Result<()> {
        use elements::{LockTime, Script};

        let tester = common::TestRunner::new()?;
        let mut mempool = tester.mempool().write().unwrap();

        let output = |tag: u8| TxOut {
            script_pubkey: Script::from(vec![0x51, tag]),
            ..Default::default()
        };
        let tx = |input: TxIn, tag: u8| Transaction {
            version: 2,
            lock_time: LockTime::ZERO,
            input: vec![input],
            output: vec![output(tag)],
        };
        let claimed = OutPoint::new("07".repeat(32).parse::<Txid>().unwrap(), 0);
        let pegin = |tag: u8| {
            tx(
                TxIn {
                    previous_output: claimed,
                    is_pegin: true,
                    ..Default::default()
                },
                tag,
            )
        };
        let a = pegin(1);
        let b = pegin(2);
        let a_out = OutPoint::new(a.txid(), 0);
        let child = tx(
            TxIn {
                previous_output: a_out,
                ..Default::default()
            },
            3,
        );
        mempool.add(
            HashMap::from([(a.txid(), a.clone()), (child.txid(), child.clone())]),
            &HashMap::from([(a_out, a.output[0].clone())]),
        );

        // A submitted claim replaces the indexed claim and its descendants.
        let submitted = HashMap::from([(b.txid(), b.clone())]);
        assert_eq!(
            mempool.conflicts_and_descendants(&submitted),
            HashSet::from([a.txid(), child.txid()])
        );

        // A fetched claim that conflicts with the indexed one is deferred.
        assert_eq!(
            mempool.apply_snapshot(HashSet::new(), submitted),
            MempoolSyncStatus::Synced
        );
        assert!(mempool.lookup_txn(&b.txid()).is_none());

        mempool.remove(HashSet::from([&a.txid(), &child.txid()]));
        assert!(mempool.pegin_claims.is_empty());
        Ok(())
    }
}
