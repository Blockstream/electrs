use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Once, RwLock};
use std::{env, net, thread};

use log::LevelFilter;
use stderrlog::StdErrLog;
use tempfile::TempDir;

use serde_json::json;
use serde_json::Value;

#[cfg(not(feature = "liquid"))]
use corepc_node::{self as noded, client::client_sync as nclient, Client, Node as NodeD};
#[cfg(feature = "liquid")]
use elementsd::{self as noded, bitcoincore_rpc as nclient, ElementsD as NodeD};

#[cfg(feature = "liquid")]
use nclient::{Client, RpcApi};

#[cfg(feature = "liquid")]
use electrs::elements::RegistryClient;
use electrs::{
    chain::{Address, BlockHash, Network, Txid},
    config::{Config, RpcLogging},
    daemon::Daemon,
    electrum::RPC as ElectrumRPC,
    metrics::Metrics,
    new_index::{ChainQuery, FetchFrom, Indexer, Mempool, MempoolSyncStatus, Query, Store},
    rest,
    signal::Waiter,
};
#[cfg(feature = "liquid")]
use url::Url;

pub struct TestRunner {
    config: Arc<Config>,
    /// bitcoind::BitcoinD or an elementsd::ElementsD in liquid mode
    node: NodeD,
    _electrsdb: TempDir, // rm'd when dropped
    indexer: Indexer,
    query: Arc<Query>,
    daemon: Arc<Daemon>,
    mempool: Arc<RwLock<Mempool>>,
    metrics: Metrics,
    metrics_addr: net::SocketAddr,
    salt_rwlock: Arc<RwLock<String>>,
}

impl TestRunner {
    pub fn new() -> Result<TestRunner> {
        Self::new_with(|_| {})
    }

    pub fn new_with(configure: impl FnOnce(&mut Config)) -> Result<TestRunner> {
        init_log();

        // Setup the bitcoind/elementsd config
        let mut node_conf = noded::Conf::default();
        {
            #[cfg(not(feature = "liquid"))]
            let node_conf = &mut node_conf;
            #[cfg(feature = "liquid")]
            let node_conf = &mut node_conf.0;

            #[cfg(feature = "liquid")]
            node_conf.args.push("-anyonecanspendaremine=1");

            node_conf.view_stdout = std::env::var_os("RUST_LOG").is_some();
        }

        // Setup node
        let node = NodeD::with_conf(noded::exe_path().unwrap(), &node_conf).unwrap();

        #[cfg(not(feature = "liquid"))]
        let (node_client, params) = (&node.client, &node.params);
        #[cfg(feature = "liquid")]
        let (node_client, params) = (node.client(), &node.params());

        log::info!("node params: {:?}", params);

        generate(node_client, 101).chain_err(|| "failed initializing blocks")?;

        // Needed to claim the initialfreecoins as our own
        // See https://github.com/ElementsProject/elements/issues/956
        #[cfg(feature = "liquid")]
        node_client.call::<Value>("rescanblockchain", &[])?;

        let mut daemon_subdir = params.cookie_file.clone();
        // drop `.cookie` filename, leaving just the network subdirectory
        daemon_subdir.pop();

        let electrsdb = tempfile::tempdir().unwrap();

        let mut config = test_config(
            electrsdb.path().to_path_buf(),
            daemon_subdir,
            params.rpc_socket.into(),
        );
        configure(&mut config);
        let config = Arc::new(config);

        let signal = Waiter::start(crossbeam_channel::never());
        let metrics_addr = rand_available_addr();
        let metrics = Metrics::new(metrics_addr);
        metrics.start();

        let daemon = Arc::new(Daemon::new(
            &config.daemon_dir,
            &config.blocks_dir,
            config.daemon_rpc_addr,
            config.daemon_rpc_fallback_addr,
            config.daemon_parallelism,
            config.cookie_getter(),
            config.network_type,
            signal.clone(),
            &metrics,
            config.daemon_conn_max_age,
        )?);

        let store = Arc::new(Store::open(&config, &metrics, true));

        let fetch_from = if !env::var("JSONRPC_IMPORT").is_ok() && !cfg!(feature = "liquid") {
            // run the initial indexing from the blk files then switch to using the jsonrpc,
            // similarly to how electrs is typically used.
            FetchFrom::BlkFiles
        } else {
            // when JSONRPC_IMPORT is set, use the jsonrpc for the initial indexing too.
            // this runs faster on small regtest chains and can be useful for quicker local development iteration.
            // this is also used on liquid regtest, which currently fails to parse the BlkFiles due to the magic bytes
            FetchFrom::Bitcoind
        };

        let mut indexer = Indexer::open(Arc::clone(&store), fetch_from, &config, &metrics);
        let tip = indexer.update(&daemon)?;
        indexer.fetch_from(FetchFrom::Bitcoind);

        let chain = Arc::new(ChainQuery::new(
            Arc::clone(&store),
            Arc::clone(&daemon),
            &config,
            &metrics,
        ));

        let mempool = Arc::new(RwLock::new(Mempool::new(
            Arc::clone(&chain),
            &metrics,
            Arc::clone(&config),
        )));
        assert_eq!(
            Mempool::update(&mempool, &daemon, &tip)?,
            MempoolSyncStatus::Synced
        );

        #[cfg(feature = "liquid")]
        let asset_registry = config
            .asset_registry_url
            .as_ref()
            .map(|url| {
                RegistryClient::with_cache_ttl(url.clone(), std::time::Duration::from_secs(1))
            })
            .transpose()
            .chain_err(|| "failed creating test asset registry client")?
            .map(Arc::new);

        let query = Arc::new(Query::new(
            Arc::clone(&chain),
            Arc::clone(&mempool),
            Arc::clone(&daemon),
            Arc::clone(&config),
            #[cfg(feature = "liquid")]
            asset_registry,
        ));

        let salt_rwlock = Arc::new(RwLock::new(String::from("foobar")));

        Ok(TestRunner {
            config,
            node,
            _electrsdb: electrsdb,
            indexer,
            query,
            daemon,
            mempool,
            metrics,
            metrics_addr,
            salt_rwlock,
        })
    }

    pub fn metrics_addr(&self) -> net::SocketAddr {
        self.metrics_addr
    }

    pub fn node_client(&self) -> &Client {
        #[cfg(not(feature = "liquid"))]
        return &self.node.client;
        #[cfg(feature = "liquid")]
        return &self.node.client();
    }

    pub fn config(&self) -> &Arc<Config> {
        &self.config
    }

    pub fn query(&self) -> &Arc<Query> {
        &self.query
    }

    pub fn mempool(&self) -> &Arc<RwLock<Mempool>> {
        &self.mempool
    }

    pub fn daemon(&self) -> &Arc<Daemon> {
        &self.daemon
    }

    pub fn sync(&mut self) -> Result<()> {
        self.sync_chain()?;
        self.sync_mempool()
    }

    pub fn sync_chain(&mut self) -> Result<BlockHash> {
        self.indexer.update(&self.daemon).map_err(Into::into)
    }

    pub fn sync_mempool(&self) -> Result<()> {
        let tip = self.query.chain().best_hash();
        assert_eq!(
            Mempool::update(&self.mempool, &self.daemon, &tip)?,
            MempoolSyncStatus::Synced
        );
        // force an update for the mempool stats, which are normally cached
        self.mempool.write().unwrap().update_backlog_stats();
        Ok(())
    }

    pub fn mine(&mut self) -> Result<BlockHash> {
        let mut generated = generate(self.node_client(), 1)?;
        self.sync()?;
        Ok(generated.remove(0))
    }

    pub fn send(&mut self, addr: &Address, amount: bitcoin::Amount) -> Result<Txid> {
        // Must use raw call() because send_to_address() expects a bitcoin::Address and not an elements::Address
        let txid = self.node_client().call(
            "sendtoaddress",
            &[addr.to_string().into(), json!(amount.to_btc())],
        )?;
        self.sync()?;
        Ok(txid)
    }

    #[cfg(not(feature = "liquid"))]
    pub fn send_multi(
        &mut self,
        addr: &Address,
        amount: bitcoin::Amount,
        count: usize,
    ) -> Result<Txid> {
        let fee = bitcoin::Amount::from_sat(50_000);
        let total_out = bitcoin::Amount::from_sat(amount.to_sat() * count as u64);

        let utxos: Vec<serde_json::Value> = self.node_client().call("listunspent", &[])?;
        let utxo = utxos
            .iter()
            .max_by(|a, b| {
                a["amount"]
                    .as_f64()
                    .unwrap()
                    .total_cmp(&b["amount"].as_f64().unwrap())
            })
            .expect("wallet has no spendable utxos");
        let input_value = bitcoin::Amount::from_btc(utxo["amount"].as_f64().unwrap()).unwrap();
        let change = input_value - total_out - fee;

        let input = bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: utxo["txid"].as_str().unwrap().parse().unwrap(),
                vout: utxo["vout"].as_u64().unwrap() as u32,
            },
            ..Default::default()
        };
        let mut outputs: Vec<bitcoin::TxOut> = (0..count)
            .map(|_| bitcoin::TxOut {
                value: amount,
                script_pubkey: addr.script_pubkey(),
            })
            .collect();
        outputs.push(bitcoin::TxOut {
            value: change,
            script_pubkey: self.newaddress()?.script_pubkey(),
        });

        let tx = bitcoin::Transaction {
            version: bitcoin::transaction::Version::TWO,
            lock_time: bitcoin::absolute::LockTime::ZERO,
            input: vec![input],
            output: outputs,
        };
        let raw_hex = bitcoin::consensus::encode::serialize_hex(&tx);
        let signed: serde_json::Value = self
            .node_client()
            .call("signrawtransactionwithwallet", &[json!(raw_hex)])?;
        let signed_hex = signed["hex"].as_str().unwrap().to_string();
        let txid: Txid = self
            .node_client()
            .call("sendrawtransaction", &[json!(signed_hex)])?;
        self.sync()?;
        Ok(txid)
    }

    #[cfg(not(feature = "liquid"))]
    pub fn consolidate(
        &mut self,
        txid: Txid,
        n_outputs: usize,
        amount_per_output: bitcoin::Amount,
        fee: bitcoin::Amount,
        to: &Address,
    ) -> Result<Txid> {
        let inputs: Vec<serde_json::Value> = (0..n_outputs as u32)
            .map(|vout| json!({ "txid": txid.to_string(), "vout": vout }))
            .collect();
        let total = bitcoin::Amount::from_sat(amount_per_output.to_sat() * n_outputs as u64);
        let output_amount = bitcoin::Amount::from_sat(total.to_sat() - fee.to_sat());
        let outputs = json!({ to.to_string(): output_amount.to_btc() });
        let raw_hex: String = self
            .node_client()
            .call("createrawtransaction", &[json!(inputs), outputs])?;
        let signed: serde_json::Value = self
            .node_client()
            .call("signrawtransactionwithwallet", &[json!(raw_hex)])?;
        let signed_hex = signed["hex"].as_str().unwrap().to_string();
        let txid: Txid = self
            .node_client()
            .call("sendrawtransaction", &[json!(signed_hex)])?;
        self.sync()?;
        Ok(txid)
    }

    #[cfg(feature = "liquid")]
    pub fn send_asset(
        &mut self,
        addr: &Address,
        amount: bitcoin::Amount,
        assetid: elements::AssetId,
    ) -> Result<Txid> {
        let txid = self.node_client().call(
            "sendtoaddress",
            &[
                addr.to_string().into(),
                json!(amount.to_btc()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                json!(assetid),
            ],
        )?;
        self.sync()?;
        Ok(txid)
    }

    /// Generate and return a new address.
    /// Returns the unconfidential address in Liquid mode, to make it interchangeable with Bitcoin addresses in tests.
    pub fn newaddress(&self) -> Result<Address> {
        #[cfg(not(feature = "liquid"))]
        return Ok(raw_new_address(self.node_client())?);

        #[cfg(feature = "liquid")]
        return Ok(self.ct_newaddress()?.1);
    }
    /// Generate a new address, returning both the confidential and non-confidential versions
    #[cfg(feature = "liquid")]
    pub fn ct_newaddress(&self) -> Result<(Address, Address)> {
        let client = self.node_client();
        let c_addr = raw_new_address(client)?;
        let mut info = client.call::<Value>("getaddressinfo", &[c_addr.to_string().into()])?;
        let uc_addr = serde_json::from_value(info["unconfidential"].take())?;
        Ok((c_addr, uc_addr))
    }

    // Utility functions to iron out some differences between `elementsd` which
    // internally uses `bitcoincore-rpc` and `corepc-node` which uses `corerpc-client`

    pub fn get_best_block_hash(&self) -> Result<BlockHash> {
        let bestblockhash = self.node_client().get_best_block_hash()?;
        #[cfg(not(feature = "liquid"))] // from corepc_types::GetBestBlockHash to bitcoin::BlockHash
        let bestblockhash = bestblockhash.0.parse().unwrap();
        #[cfg(feature = "liquid")] // from bitcoin::BlockHash to elements::BlockHash
        let bestblockhash = BlockHash::from_raw_hash(bestblockhash.to_raw_hash());
        Ok(bestblockhash)
    }

    pub fn get_block_count(&self) -> Result<u64> {
        let blockcount = self.node_client().get_block_count()?;
        #[cfg(not(feature = "liquid"))]
        let blockcount = blockcount.0;
        Ok(blockcount)
    }

    pub fn get_block_hash(&self, height: u64) -> Result<BlockHash> {
        let blockhash = self.node_client().get_block_hash(height)?;
        #[cfg(not(feature = "liquid"))] // from corepc_types::GetBlockHash to bitcoin::BlockHash
        let blockhash = blockhash.block_hash().unwrap();
        #[cfg(feature = "liquid")] // from bitcoin::BlockHash to elements::BlockHash
        let blockhash = BlockHash::from_raw_hash(blockhash.to_raw_hash());
        Ok(blockhash)
    }

    // currently not used in liquid mode

    #[cfg(not(feature = "liquid"))]
    pub fn get_raw_transaction(&self, txid: Txid) -> Result<bitcoin::Transaction> {
        Ok(self
            .node_client()
            .get_raw_transaction(txid)?
            .transaction()
            .unwrap())
    }

    /// Number of client-proxied daemon RPCs that completed with the given `result` label.
    pub fn proxied_rpc_count(&self, result: &str) -> f64 {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == "daemon_rpc_proxied")
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.name() == "result" && label.value() == result)
            })
            .map(|metric| metric.get_counter().value())
            .sum()
    }

    pub fn counter_value(&self, name: &str) -> f64 {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|metric| metric.get_counter().value())
            .sum()
    }

    pub fn gauge_value(&self, name: &str) -> f64 {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|metric| metric.get_gauge().value())
            .sum()
    }

    pub fn histogram_count(&self, name: &str, label: &str, value: &str) -> u64 {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|entry| entry.name() == label && entry.value() == value)
            })
            .map(|metric| metric.get_histogram().get_sample_count())
            .sum()
    }

    /// Number of observations of each `rest_request_duration_seconds` series, keyed by its
    /// (method, route, status) labels.
    pub fn rest_request_counts(&self) -> HashMap<(String, String, String), u64> {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == "rest_request_duration_seconds")
            .flat_map(|family| family.get_metric())
            .map(|metric| {
                let label = |name: &str| {
                    metric
                        .get_label()
                        .iter()
                        .find(|label| label.name() == name)
                        .map(|label| label.value().to_string())
                        .unwrap_or_default()
                };
                (
                    (label("method"), label("route"), label("status")),
                    metric.get_histogram().get_sample_count(),
                )
            })
            .collect()
    }

    pub fn labeled_counter_value(&self, name: &str, label: &str, value: &str) -> f64 {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|l| l.name() == label && l.value() == value)
            })
            .map(|metric| metric.get_counter().value())
            .sum()
    }

    /// (observation count, sum, cumulative count per finite upper bound) of an unlabeled histogram.
    pub fn histogram_snapshot(&self, name: &str) -> (u64, f64, Vec<(f64, u64)>) {
        self.metrics
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|metric| {
                let histogram = metric.get_histogram();
                let buckets = histogram
                    .get_bucket()
                    .iter()
                    .map(|b| (b.upper_bound(), b.cumulative_count()))
                    .collect();
                (
                    histogram.get_sample_count(),
                    histogram.get_sample_sum(),
                    buckets,
                )
            })
            .next()
            .unwrap_or_default()
    }
}

pub fn init_rest_tester() -> Result<(rest::Handle, net::SocketAddr, TestRunner)> {
    init_rest_tester_with(|_| {})
}
pub fn init_rest_tester_with(
    configure: impl FnOnce(&mut Config),
) -> Result<(rest::Handle, net::SocketAddr, TestRunner)> {
    let tester = TestRunner::new_with(configure)?;
    let addr = tester.config.http_addr;
    let rest_server = rest::start(
        Arc::clone(&tester.config),
        Arc::clone(&tester.query),
        &tester.metrics,
    );
    wait_for_tcp(addr, "REST");
    Ok((rest_server, addr, tester))
}

#[cfg(feature = "liquid")]
pub fn init_rest_tester_with_asset_registry(
    asset_registry_url: Url,
    cors: Option<String>,
) -> Result<(rest::Handle, net::SocketAddr, TestRunner)> {
    init_rest_tester_with(|config| {
        config.asset_registry_url = Some(asset_registry_url);
        config.cors = cors;
    })
}
pub fn init_electrum_tester() -> Result<(ElectrumRPC, net::SocketAddr, TestRunner)> {
    init_electrum_tester_with_config(|_| {})
}

pub fn init_electrum_tester_with_config(
    configure: impl FnOnce(&mut Config),
) -> Result<(ElectrumRPC, net::SocketAddr, TestRunner)> {
    let tester = TestRunner::new_with(configure)?;
    let addr = tester.config.electrum_rpc_addr;
    let electrum_server = ElectrumRPC::start(
        Arc::clone(&tester.config),
        Arc::clone(&tester.query),
        &tester.metrics,
        Arc::clone(&tester.salt_rwlock),
    );
    wait_for_tcp(addr, "Electrum");
    Ok((electrum_server, addr, tester))
}

fn wait_for_tcp(addr: net::SocketAddr, name: &str) {
    for _ in 0..50 {
        if net::TcpStream::connect(addr).is_ok() {
            log::info!("{} server running on {}", name, addr);
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("{} server failed to start on {}", name, addr);
}

#[cfg(not(feature = "liquid"))]
fn raw_new_address(client: &Client) -> nclient::Result<Address<bitcoin::address::NetworkChecked>> {
    Ok(client
        .get_new_address(None, None)?
        .address()
        .unwrap()
        .assume_checked())
}

// Returns the confidential address
#[cfg(feature = "liquid")]
fn raw_new_address(client: &Client) -> nclient::Result<Address> {
    // Must use raw call() because get_new_address() returns a bitcoin::Address and not an elements::Address
    Ok(client.call::<Address>("getnewaddress", &[])?)
}

fn generate(client: &Client, num_blocks: u32) -> nclient::Result<Vec<BlockHash>> {
    let addr = raw_new_address(client)?;
    client.call(
        "generatetoaddress",
        &[num_blocks.into(), addr.to_string().into()],
    )
}

fn init_log() -> StdErrLog {
    static ONCE: Once = Once::new();
    let mut log = stderrlog::new();
    match std::env::var("RUST_LOG") {
        Ok(e) => log.verbosity(LevelFilter::from_str(&e).unwrap_or(LevelFilter::Off)),
        Err(_) => log.verbosity(0),
    };

    // log.timestamp(stderrlog::Timestamp::Millisecond        );
    ONCE.call_once(|| log.init().expect("logging initialization failed"));
    log
}

fn rand_available_addr() -> net::SocketAddr {
    use std::collections::HashSet;
    use std::sync::Mutex;

    lazy_static::lazy_static! {
        static ref USED_PORTS: Mutex<HashSet<u16>> = Mutex::new(HashSet::new());
    }

    loop {
        let mut used = USED_PORTS.lock().unwrap();
        let socket = net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        if used.insert(addr.port()) {
            return addr;
        }
    }
}

error_chain::error_chain! {
    types {
        Error, ErrorKind, ResultExt, Result;
    }

    errors {
        Electrs(e: electrs::errors::Error) {
            description("Electrs error")
            display("Electrs error: {:?}", e)
        }

        BitcoindRpc(e: nclient::Error) {
            description("Bitcoind RPC error")
            display("Bitcoind RPC error: {:?}", e)
        }

        Io(e: std::io::Error) {
            description("IO error")
            display("IO error: {:?}", e)
        }
        Ureq(e: ureq::Error) {
            description("ureq error")
            display("ureq error: {:?}", e)
        }
        Json(e: serde_json::Error) {
            description("JSON error")
            display("JSON error: {:?}", e)
        }
    }
}

impl From<electrs::errors::Error> for Error {
    fn from(e: electrs::errors::Error) -> Self {
        Error::from(ErrorKind::Electrs(e))
    }
}
impl From<nclient::Error> for Error {
    fn from(e: nclient::Error) -> Self {
        Error::from(ErrorKind::BitcoindRpc(e))
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::from(ErrorKind::Io(e))
    }
}
impl From<ureq::Error> for Error {
    fn from(e: ureq::Error) -> Self {
        Error::from(ErrorKind::Ureq(e))
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::from(ErrorKind::Json(e))
    }
}

pub fn test_config(
    db_path: std::path::PathBuf,
    daemon_dir: std::path::PathBuf,
    daemon_rpc_addr: net::SocketAddr,
) -> Config {
    Config {
        log: init_log(),
        network_type: {
            #[cfg(not(feature = "liquid"))]
            {
                Network::Regtest
            }
            #[cfg(feature = "liquid")]
            {
                Network::LiquidRegtest
            }
        },
        db_path,
        daemon_dir: daemon_dir.clone(),
        daemon_parallelism: 3,
        daemon_conn_max_age: None,
        blocks_dir: daemon_dir.join("blocks"),
        daemon_rpc_addr,
        daemon_rpc_fallback_addr: None,
        cookie: None,
        electrum_rpc_addr: rand_available_addr(),
        electrum_rpc_conn_max_age: None,
        electrum_rpc_write_timeout: Some(std::time::Duration::from_secs(30)),
        electrum_rpc_max_request_num_bytes: 1_048_576,
        #[cfg(not(feature = "liquid"))]
        electrum_rpc_max_response_num_bytes: 8_388_608,
        #[cfg(feature = "liquid")]
        electrum_rpc_max_response_num_bytes: 33_554_432,
        #[cfg(not(feature = "liquid"))]
        electrum_rpc_global_response_budget_bytes: 67_108_864,
        #[cfg(feature = "liquid")]
        electrum_rpc_global_response_budget_bytes: 268_435_456,
        electrum_rpc_max_fd_usage_percent: 0,
        http_addr: rand_available_addr(),
        http_socket_file: None,
        monitoring_addr: rand_available_addr(),
        jsonrpc_import: false,
        light_mode: false,
        address_search: true,
        index_unspendables: false,
        enable_mining_rest: true,
        cors: None,
        precache_scripts: None,
        utxos_limit: 100,
        history_scan_limit: 100_000,
        utxos_checkpoint_limit: 1_000,
        electrum_txs_limit: 100,
        electrum_subscription_limit: 10_000,
        electrum_checkpoint_proof_concurrency_limit: 2,
        electrum_checkpoint_merkle_cache_mb: 256,
        electrum_banner: "".into(),
        rpc_logging: RpcLogging::default(),
        zmq_addr: None,

        #[cfg(feature = "liquid")]
        asset_registry_url: None,
        #[cfg(feature = "liquid")]
        parent_network: bitcoin::Network::Regtest,
        db_block_cache_mb: 8,
        db_parallelism: 2,
        db_write_buffer_size_mb: 256,
        initial_sync_batch_size: 250,
        db_cache_index_filter_blocks: false,
        electrum_public_hosts: None,
        #[cfg(feature = "electrum-discovery")]
        electrum_announce: false,
        #[cfg(feature = "electrum-discovery")]
        tor_proxy: None,
        #[cfg(feature = "electrum-discovery")]
        electrum_blacklist_url: None,
    }
}

/// A controlled JSON-RPC server that accepts the daemon client's LF-only HTTP headers.
///
/// Failures stay bounded: a panicking `reply` becomes a JSON-RPC error (so the client
/// fails instead of reconnecting forever) and is recorded for `assert_no_panics`, and
/// teardown never panics, so an already-failing test reports its own assertion.
pub struct MockRpc {
    addr: net::SocketAddr,
    stop: Arc<std::sync::atomic::AtomicBool>,
    panics: Arc<std::sync::Mutex<Vec<String>>>,
    worker: Option<thread::JoinHandle<()>>,
}

type Reply = dyn Fn(&str, &Value) -> std::result::Result<Value, Value> + Send + Sync;

impl MockRpc {
    pub fn new(
        reply: impl Fn(&str, &Value) -> std::result::Result<Value, Value> + Send + Sync + 'static,
    ) -> Self {
        use std::sync::atomic::{AtomicBool, Ordering};
        let listener = net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let panics = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stopped = Arc::clone(&stop);
        let recorded = Arc::clone(&panics);
        let reply: Arc<Reply> = Arc::new(reply);
        let worker = thread::spawn(move || {
            let mut clients = Vec::new();
            let mut sockets = Vec::new();
            for socket in listener.incoming() {
                if stopped.load(Ordering::SeqCst) {
                    break;
                }
                let socket = match socket {
                    Ok(socket) => socket,
                    Err(_) => continue,
                };
                if let Ok(clone) = socket.try_clone() {
                    sockets.push(clone);
                }
                let reply = Arc::clone(&reply);
                let recorded = Arc::clone(&recorded);
                clients.push(thread::spawn(move || {
                    serve_rpc_connection(socket, &*reply, &recorded)
                }));
            }
            for socket in sockets {
                let _ = socket.shutdown(net::Shutdown::Both);
            }
            for client in clients {
                let _ = client.join();
            }
        });
        Self {
            addr,
            stop,
            panics,
            worker: Some(worker),
        }
    }

    pub fn addr(&self) -> net::SocketAddr {
        self.addr
    }

    /// Fail the calling test if any `reply` invocation panicked.
    pub fn assert_no_panics(&self) {
        let panics = self.panics.lock().unwrap();
        assert!(
            panics.is_empty(),
            "mock RPC handler panicked: {:?}",
            *panics
        );
    }
}

fn serve_rpc_connection(
    socket: net::TcpStream,
    reply: &Reply,
    panics: &std::sync::Mutex<Vec<String>>,
) {
    use std::io::Write;
    if socket
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .is_err()
    {
        return;
    }
    let mut reader = std::io::BufReader::new(socket);
    while let Some(body) = read_rpc_request(&mut reader) {
        let method = body["method"].as_str().unwrap_or_default().to_owned();
        let result = match method.as_str() {
            "getnetworkinfo" => {
                Ok(json!({"version": 290000, "subversion": "test", "relayfee": 0.00001}))
            }
            "uptime" => Ok(json!(0)),
            method => std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                reply(method, &body["params"])
            }))
            .unwrap_or_else(|panic| {
                let message = panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_else(|| "non-string panic".to_owned());
                let message = format!("{}: {}", method, message);
                panics.lock().unwrap().push(message.clone());
                Err(json!({"code": -32603, "message": message}))
            }),
        };
        let (result, error) = match result {
            Ok(result) => (result, Value::Null),
            Err(error) => (Value::Null, error),
        };
        let response = json!({"id": body["id"], "result": result, "error": error}).to_string();
        if write!(
            reader.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
            response.len(),
            response
        )
        .is_err()
        {
            // A deadline may close the client connection before the reply.
            return;
        }
    }
}

// None on EOF, timeout, or a malformed request; the caller then closes the connection.
fn read_rpc_request(reader: &mut impl std::io::BufRead) -> Option<Value> {
    let mut line = String::new();
    if !matches!(reader.read_line(&mut line), Ok(n) if n > 0) {
        return None;
    }
    let mut length = 0;
    loop {
        line.clear();
        if !matches!(reader.read_line(&mut line), Ok(n) if n > 0) {
            return None;
        }
        if line.trim().is_empty() {
            break;
        }
        if let Some(value) = line.strip_prefix("Content-Length:") {
            length = value.trim().parse().ok()?;
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    serde_json::from_slice(&body).ok()
}

pub fn test_daemon(config: &Config, metrics: &Metrics) -> Arc<Daemon> {
    Arc::new(
        Daemon::new(
            &config.daemon_dir,
            &config.blocks_dir,
            config.daemon_rpc_addr,
            None,
            config.daemon_parallelism,
            config.cookie_getter(),
            config.network_type,
            Waiter::start(crossbeam_channel::never()),
            metrics,
            None,
        )
        .unwrap(),
    )
}

impl Drop for MockRpc {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = net::TcpStream::connect(self.addr);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
