use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, TryLockError};
use std::time::{Duration, Instant};

use crate::chain::{deserialize, Network, OutPoint, Transaction, Txid, Wtxid};
use crate::config::Config;
use crate::daemon::{Daemon, SubmitPackageResult};
use crate::errors::*;
use crate::new_index::block_template::BlockTemplateCache;
use crate::new_index::{ChainQuery, Mempool, ScriptStats, SpendingInput, Utxo};
use crate::util::{is_spendable, BlockId, Bytes, TransactionStatus};

use bitcoin::hex::FromHex;
use electrs_macros::trace;
use error_chain::ChainedError;
use hyper::body::Bytes as BodyBytes;

#[cfg(feature = "liquid")]
use crate::{
    chain::AssetId,
    elements::{
        ebcompact::TxidCompat, lookup_asset, AssetMeta, AssetSearchFilters, AssetSorting,
        LiquidAsset, RegistryAssetLookup, RegistryClient, RegistryError,
    },
};

const FEE_ESTIMATES_TTL: u64 = 60; // seconds

/// Maximum number of transactions accepted in a single package submission, matching Bitcoin
/// Core's `submitpackage` limit (MAX_PACKAGE_COUNT). Enforced here so every entry point (REST
/// `/txs/package`, Electrum `blockchain.transaction.broadcast_package`) rejects oversized
/// packages locally, before anything is forwarded to the daemon.
pub const MAX_PACKAGE_TXS: usize = 25;

const CONF_TARGETS: [u16; 28] = [
    1u16, 2u16, 3u16, 4u16, 5u16, 6u16, 7u16, 8u16, 9u16, 10u16, 11u16, 12u16, 13u16, 14u16, 15u16,
    16u16, 17u16, 18u16, 19u16, 20u16, 21u16, 22u16, 23u16, 24u16, 25u16, 144u16, 504u16, 1008u16,
];

pub struct Query {
    chain: Arc<ChainQuery>, // TODO: should be used as read-only
    mempool: Arc<RwLock<Mempool>>,
    daemon: Arc<Daemon>,
    config: Arc<Config>,
    cached_estimates: RwLock<(HashMap<u16, f64>, Option<Instant>)>,
    estimates_refresh: Mutex<()>,
    cached_relayfee: RwLock<Option<f64>>,
    relayfee_refresh: Mutex<()>,
    cached_block_template: BlockTemplateCache,
    #[cfg(feature = "liquid")]
    asset_registry: Option<Arc<RegistryClient>>,
}

#[cfg(feature = "liquid")]
#[derive(Debug)]
pub enum AssetRegistryStatus {
    NotRequested,
    Available,
    Stale,
    NotFound,
    Unavailable(RegistryError),
}

#[cfg(feature = "liquid")]
impl AssetRegistryStatus {
    pub fn label(&self) -> Option<&'static str> {
        match self {
            AssetRegistryStatus::NotRequested => None,
            AssetRegistryStatus::Available => Some("available"),
            AssetRegistryStatus::Stale => Some("stale"),
            AssetRegistryStatus::NotFound => Some("not_found"),
            AssetRegistryStatus::Unavailable(_) => Some("unavailable"),
        }
    }
}

#[cfg(feature = "liquid")]
pub struct AssetLookup {
    pub asset: LiquidAsset,
    pub registry_status: AssetRegistryStatus,
}

impl Query {
    #[cfg(not(feature = "liquid"))]
    pub fn new(
        chain: Arc<ChainQuery>,
        mempool: Arc<RwLock<Mempool>>,
        daemon: Arc<Daemon>,
        config: Arc<Config>,
    ) -> Self {
        Query {
            chain,
            mempool,
            daemon,
            config,
            cached_estimates: RwLock::new((HashMap::new(), None)),
            estimates_refresh: Mutex::new(()),
            cached_relayfee: RwLock::new(None),
            relayfee_refresh: Mutex::new(()),
            cached_block_template: BlockTemplateCache::new(),
        }
    }

    pub fn chain(&self) -> &ChainQuery {
        &self.chain
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn network(&self) -> Network {
        self.config.network_type
    }

    pub fn mempool(&self) -> RwLockReadGuard<'_, Mempool> {
        self.mempool.read().unwrap_or_else(|e| e.into_inner())
    }

    #[trace]
    pub fn broadcast_raw(&self, txhex: &str) -> Result<(Txid, bool)> {
        let revision = self.mempool().revision();
        let txid = self.daemon.broadcast_raw(txhex)?;
        // sendrawtransaction also succeeds when a same-txid tx with a different witness is
        // already in the mempool, so the submitted hex may not be the daemon's copy.
        let indexed = self.index_broadcast(&[txid], HashMap::new(), revision);
        Ok((txid, indexed))
    }

    /// Index accepted transactions locally, taking those in `known` as-is and fetching the rest
    /// from the daemon. The daemon already accepted them, so failures are logged, not returned.
    /// Returns `true` if the transactions were indexed locally, `false` if deferred to the next
    /// mempool sync.
    fn index_broadcast(
        &self,
        accepted_txids: &[Txid],
        known: HashMap<Txid, Transaction>,
        revision: u64,
    ) -> bool {
        if let Err(e) =
            Mempool::ensure_txs_at(&self.mempool, &self.daemon, accepted_txids, known, revision)
        {
            warn!(
                "accepted transactions not yet indexed locally, visible after the next mempool sync: {}",
                e.display_chain()
            );
            return false;
        }
        true
    }

    #[trace]
    pub fn submit_package(
        &self,
        txhex: Vec<String>,
        maxfeerate: Option<f64>,
        maxburnamount: Option<f64>,
    ) -> Result<(SubmitPackageResult, bool)> {
        ensure!(
            txhex.len() <= MAX_PACKAGE_TXS,
            ErrorKind::InvalidParams(format!(
                "Exceeded maximum of {} transactions",
                MAX_PACKAGE_TXS
            ))
        );
        let revision = self.mempool().revision();
        let result = self
            .daemon
            .submit_package(txhex.clone(), maxfeerate, maxburnamount)?;
        // Add accepted txs to the local mempool so subscription status updates reflect them
        // immediately (they read from the local mempool), mirroring broadcast_raw() above.
        let accepted_txids = result.accepted_txids();
        let indexed = if !accepted_txids.is_empty() {
            let known = submitted_txs(&txhex, &result.accepted_as_submitted());
            self.index_broadcast(&accepted_txids, known, revision)
        } else {
            true
        };
        Ok((result, indexed))
    }

    #[trace]
    pub async fn getblocktemplate(&self) -> Result<BodyBytes> {
        self.cached_block_template
            .get(
                Arc::clone(&self.chain),
                Arc::clone(&self.daemon),
                self.config.network_type,
            )
            .await
    }

    #[trace]
    pub fn utxo(&self, scripthash: &[u8]) -> Result<Vec<Utxo>> {
        let mut utxos = self.chain.utxo(scripthash, self.config.utxos_limit)?;
        let mempool = self.mempool();
        utxos.retain(|utxo| !mempool.has_spend(&OutPoint::from(utxo)));
        utxos.extend(mempool.utxo(scripthash)?);
        ensure!(
            utxos.len() <= self.config.utxos_limit,
            ErrorKind::TooManyUtxos
        );
        Ok(utxos)
    }

    #[trace]
    pub fn history_txids(&self, scripthash: &[u8], limit: usize) -> Vec<(Txid, Option<BlockId>)> {
        let confirmed_txids = self.chain.history_txids(scripthash, limit);
        let confirmed_len = confirmed_txids.len();
        let confirmed_txids = confirmed_txids.into_iter().map(|(tx, b)| (tx, Some(b)));

        let mempool_txids = self
            .mempool()
            .history_txids(scripthash, limit - confirmed_len)
            .into_iter()
            .map(|tx| (tx, None));

        confirmed_txids.chain(mempool_txids).collect()
    }

    pub fn stats(&self, scripthash: &[u8]) -> Result<(ScriptStats, ScriptStats)> {
        Ok((
            self.chain.stats(scripthash)?,
            self.mempool().stats(scripthash)?,
        ))
    }

    #[trace]
    pub fn lookup_txn(&self, txid: &Txid) -> Result<Option<Transaction>> {
        Ok(self
            .chain
            .lookup_txn(txid, None)?
            .or_else(|| self.mempool().lookup_txn(txid)))
    }

    #[trace]
    pub fn lookup_raw_txn(&self, txid: &Txid) -> Option<Bytes> {
        self.chain
            .lookup_raw_txn(txid, None)
            .or_else(|| self.mempool().lookup_raw_txn(txid))
    }

    #[trace]
    pub fn lookup_spend(&self, outpoint: &OutPoint) -> Option<SpendingInput> {
        self.chain
            .lookup_spend(outpoint)
            .or_else(|| self.mempool().lookup_spend(outpoint))
    }

    #[trace]
    pub fn lookup_tx_spends(&self, tx: &Transaction) -> Vec<Option<SpendingInput>> {
        let txid = tx.compute_txid();
        let outpoints = tx
            .output
            .iter()
            .enumerate()
            .filter(|(_, txout)| is_spendable(txout))
            .map(|(vout, _)| OutPoint::new(txid, vout as u32))
            .collect::<BTreeSet<_>>();

        // First fetch all confirmed spends using a MultiGet operation,
        // then fall back to the mempool for any outpoints not spent on-chain
        let mut chain_spends = self.chain.lookup_spends(outpoints);
        let mempool = self.mempool();
        tx.output
            .iter()
            .enumerate()
            .map(|(vout, txout)| {
                if is_spendable(txout) {
                    let outpoint = OutPoint::new(txid, vout as u32);
                    chain_spends
                        .remove(&outpoint)
                        .or_else(|| mempool.lookup_spend(&outpoint))
                } else {
                    None
                }
            })
            .collect()
    }

    #[trace]
    pub fn get_tx_status(&self, txid: &Txid) -> TransactionStatus {
        TransactionStatus::from(self.chain.tx_confirming_block(txid))
    }

    #[trace]
    pub fn get_mempool_tx_fee(&self, txid: &Txid) -> Option<u64> {
        self.mempool().get_tx_fee(txid)
    }

    #[trace]
    pub fn has_unconfirmed_parents(&self, txid: &Txid) -> bool {
        self.mempool().has_unconfirmed_parents(txid)
    }

    #[trace]
    pub fn estimate_fee(&self, conf_target: u16) -> Option<f64> {
        if self.config.network_type.is_regtest() {
            return self.get_relayfee().ok();
        }
        if let (ref cache, Some(cache_time)) = *self.cached_estimates.read().unwrap() {
            if cache_time.elapsed() < Duration::from_secs(FEE_ESTIMATES_TTL) {
                return cache.get(&conf_target).copied();
            }
        }

        self.refresh_fee_estimates_if_stale();
        self.cached_estimates
            .read()
            .unwrap()
            .0
            .get(&conf_target)
            .copied()
    }

    #[trace]
    pub fn estimate_fee_map(&self) -> HashMap<u16, f64> {
        if let (ref cache, Some(cache_time)) = *self.cached_estimates.read().unwrap() {
            if cache_time.elapsed() < Duration::from_secs(FEE_ESTIMATES_TTL) {
                return cache.clone();
            }
        }

        self.refresh_fee_estimates_if_stale();
        self.cached_estimates.read().unwrap().0.clone()
    }

    #[trace]
    fn refresh_fee_estimates_if_stale(&self) {
        let _guard = match self.estimates_refresh.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                if self.cached_estimates.read().unwrap().1.is_some() {
                    return;
                }
                self.estimates_refresh
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            }
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        };
        if let (_, Some(cache_time)) = *self.cached_estimates.read().unwrap() {
            if cache_time.elapsed() < Duration::from_secs(FEE_ESTIMATES_TTL) {
                return;
            }
        }
        self.update_fee_estimates();
    }

    #[trace]
    fn update_fee_estimates(&self) {
        match self.daemon.estimatesmartfee_batch(&CONF_TARGETS) {
            Ok(estimates) => {
                *self.cached_estimates.write().unwrap() = (estimates, Some(Instant::now()));
            }
            Err(err) => {
                warn!("failed estimating feerates: {:?}", err);
            }
        }
    }

    #[trace]
    pub fn get_relayfee(&self) -> Result<f64> {
        if let Some(cached) = *self.cached_relayfee.read().unwrap() {
            return Ok(cached);
        }

        let _guard = self
            .relayfee_refresh
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(cached) = *self.cached_relayfee.read().unwrap() {
            return Ok(cached);
        }

        let relayfee = self.daemon.get_relayfee()?;
        self.cached_relayfee.write().unwrap().replace(relayfee);
        Ok(relayfee)
    }

    #[cfg(feature = "liquid")]
    pub fn new(
        chain: Arc<ChainQuery>,
        mempool: Arc<RwLock<Mempool>>,
        daemon: Arc<Daemon>,
        config: Arc<Config>,
        asset_registry: Option<Arc<RegistryClient>>,
    ) -> Self {
        Query {
            chain,
            mempool,
            daemon,
            config,
            asset_registry,
            cached_estimates: RwLock::new((HashMap::new(), None)),
            estimates_refresh: Mutex::new(()),
            cached_relayfee: RwLock::new(None),
            relayfee_refresh: Mutex::new(()),
            cached_block_template: BlockTemplateCache::new(),
        }
    }

    #[cfg(feature = "liquid")]
    #[trace]
    pub fn lookup_asset_local(&self, asset_id: &AssetId) -> Result<Option<LiquidAsset>> {
        lookup_asset(self, asset_id, None)
    }

    /// The local lookup is blocking and stays with the caller, which decides how to run it
    /// off the async runtime and how to report its failures.
    #[cfg(feature = "liquid")]
    #[trace]
    pub async fn attach_registry_metadata(
        &self,
        asset_id: &AssetId,
        mut asset: LiquidAsset,
    ) -> AssetLookup {
        let registry = match (&asset, &self.asset_registry) {
            (LiquidAsset::Issued(_), Some(registry)) => registry,
            _ => {
                return AssetLookup {
                    asset,
                    registry_status: AssetRegistryStatus::NotRequested,
                }
            }
        };

        let (metadata, registry_status) = match registry.get_asset_with_status(asset_id).await {
            Ok(RegistryAssetLookup::Fresh(Some(registry_asset))) => {
                (Some(registry_asset), AssetRegistryStatus::Available)
            }
            Ok(RegistryAssetLookup::Fresh(None)) => (None, AssetRegistryStatus::NotFound),
            Ok(RegistryAssetLookup::Stale(registry_asset)) => {
                (Some(registry_asset), AssetRegistryStatus::Stale)
            }
            Err(error) => (None, AssetRegistryStatus::Unavailable(error)),
        };
        if let (LiquidAsset::Issued(issued), Some(registry_asset)) = (&mut asset, metadata) {
            issued.meta = Some(AssetMeta::from_registry_asset(registry_asset));
        }

        AssetLookup {
            asset,
            registry_status,
        }
    }

    #[cfg(feature = "liquid")]
    #[trace]
    pub async fn list_registry_assets(
        self: Arc<Self>,
        start_index: usize,
        limit: usize,
        sorting: AssetSorting,
        filters: AssetSearchFilters,
    ) -> std::result::Result<(usize, Vec<LiquidAsset>), RegistryError> {
        let registry = match &self.asset_registry {
            None => return Ok((0, vec![])),
            Some(registry) => Arc::clone(registry),
        };

        let page = match registry
            .list_assets(start_index, limit, sorting, &filters)
            .await
        {
            Ok(page) => page,
            Err(error) => {
                warn!("asset registry list request failed error='{}'", error);
                return Err(error);
            }
        };
        let total_count = page.total_count;
        let items = page.items;
        let query = Arc::clone(&self);
        let (missing, results) = tokio::task::spawn_blocking(
            move || -> std::result::Result<(Vec<AssetId>, Vec<LiquidAsset>), RegistryError> {
                let mut results = Vec::with_capacity(items.len());
                let mut missing = Vec::new();
                for registry_asset in items {
                    let asset_id = registry_asset.asset_id;
                    let metadata = AssetMeta::from_registry_asset(Arc::new(registry_asset));
                    match lookup_asset(&query, &asset_id, Some(metadata))
                        .map_err(|error| RegistryError::LocalLookup(error.to_string()))?
                    {
                        Some(asset) => results.push(asset),
                        None => missing.push(asset_id),
                    }
                }
                Ok((missing, results))
            },
        )
        .await
        .map_err(|err| {
            RegistryError::LocalLookup(format!("asset registry lookup task failed: {}", err))
        })??;

        // Dropping these would leave the page inconsistent with the registry's total.
        if !missing.is_empty() {
            const LOGGED_MISSING_ASSETS: usize = 5;
            let error = RegistryError::LocalIndexBehind(format!(
                "registered assets not yet available in the local index count='{}' \
                 first_asset_ids='{}'",
                missing.len(),
                missing
                    .iter()
                    .take(LOGGED_MISSING_ASSETS)
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            ));
            warn!("asset registry list request failed error='{}'", error);
            return Err(error);
        }
        Ok((total_count, results))
    }
}

/// Parse the submitted package transactions that the daemon holds exactly as submitted, matching
/// both txid and wtxid.
fn submitted_txs(txhexes: &[String], submitted: &[(Txid, Wtxid)]) -> HashMap<Txid, Transaction> {
    txhexes
        .iter()
        .filter_map(|txhex| Vec::<u8>::from_hex(txhex).ok())
        .filter_map(|bytes| deserialize::<Transaction>(&bytes).ok())
        .filter(|tx| submitted.contains(&(tx.compute_txid(), tx.compute_wtxid())))
        .map(|tx| (tx.compute_txid(), tx))
        .collect()
}

#[cfg(all(test, not(feature = "liquid")))]
mod tests {
    use super::submitted_txs;
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::{
        absolute, transaction, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, Witness,
    };

    fn tx_with_witness(item: &[u8]) -> Transaction {
        Transaction {
            version: transaction::Version::TWO,
            lock_time: absolute::LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::null(),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[item]),
            }],
            output: vec![],
        }
    }

    #[test]
    fn submitted_txs_require_matching_txid_and_wtxid() {
        let submitted = tx_with_witness(&[1]);
        let other = tx_with_witness(&[2]);
        let txhexes = vec![serialize_hex(&submitted)];

        let matching = [(submitted.compute_txid(), submitted.compute_wtxid())];
        assert_eq!(
            submitted_txs(&txhexes, &matching).get(&submitted.compute_txid()),
            Some(&submitted)
        );

        let other_witness = [(submitted.compute_txid(), other.compute_wtxid())];
        assert!(submitted_txs(&txhexes, &other_witness).is_empty());

        assert!(submitted_txs(&txhexes, &[]).is_empty());
    }
}
