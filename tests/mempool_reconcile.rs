//! Replacement reconciliation in the local mempool view (issue #236).
//!
//! broadcast_raw() and submit_package() index accepted transactions immediately, outside the
//! periodic sync. These tests check that a submitted replacement evicts the transactions it
//! replaces along with their descendants, that a replacement which cannot be indexed leaves the
//! view untouched, that a periodic sync evicts before it fetches, and that a sync whose daemon
//! snapshot predates a local submission does not undo or double-apply it.
#![cfg(not(feature = "liquid"))]

use std::net;

use bitcoin::{Address, Amount};
use serde_json::{json, Value};

use electrs::chain::Txid;
use electrs::new_index::{Mempool, MempoolSyncStatus, SnapshotFetch};

pub mod common;

use common::{Result, TestRunner};

/// Opts into BIP125 replacement explicitly, so the tests do not depend on full-RBF defaults.
const RBF_SEQUENCE: u32 = 0xffff_fffd;

#[derive(Clone, Debug)]
struct Coin {
    txid: Txid,
    vout: u32,
    value: u64,
    script_hex: String,
}

struct Spend {
    txid: Txid,
    hex: String,
    out: Coin,
    addr: Address,
}

/// Send a fresh output to the wallet and confirm it.
fn confirmed_coin(tester: &mut TestRunner) -> Result<(Coin, Address)> {
    let addr = tester.newaddress()?;
    let txid = tester.send(&addr, Amount::from_sat(1_000_000))?;
    // Read it while still in the mempool: the test node has no txindex.
    let tx = tester.get_raw_transaction(txid)?;
    tester.mine()?;
    let script = addr.script_pubkey();
    let (vout, txout) = tx
        .output
        .iter()
        .enumerate()
        .find(|(_, out)| out.script_pubkey == script)
        .expect("output to the new address");
    let coin = Coin {
        txid,
        vout: vout as u32,
        value: txout.value.to_sat(),
        script_hex: script.to_hex_string(),
    };
    Ok((coin, addr))
}

/// Fund a wallet output and confirm it in a block of its own that electrs has not indexed yet,
/// leaving the rest of bitcoind's mempool unconfirmed.
fn unindexed_confirmed_coin(tester: &TestRunner) -> Result<Coin> {
    let addr = tester.newaddress()?;
    let txid: Txid = tester.node_client().call(
        "sendtoaddress",
        &[
            json!(addr.to_string()),
            json!(Amount::from_sat(1_000_000).to_btc()),
        ],
    )?;
    let tx = tester.get_raw_transaction(txid)?;
    let miner = tester.newaddress()?;
    tester.node_client().call::<Value>(
        "generateblock",
        &[json!(miner.to_string()), json!([txid.to_string()])],
    )?;
    let script = addr.script_pubkey();
    let (vout, txout) = tx
        .output
        .iter()
        .enumerate()
        .find(|(_, out)| out.script_pubkey == script)
        .expect("output to the new address");
    Ok(Coin {
        txid,
        vout: vout as u32,
        value: txout.value.to_sat(),
        script_hex: script.to_hex_string(),
    })
}

/// Build and sign, without broadcasting, a transaction spending `inputs` to one new address.
fn spend(tester: &TestRunner, inputs: &[&Coin], fee: u64) -> Result<Spend> {
    let addr = tester.newaddress()?;
    let value = inputs.iter().map(|coin| coin.value).sum::<u64>() - fee;
    let raw_inputs: Vec<Value> = inputs
        .iter()
        .map(|coin| json!({"txid": coin.txid.to_string(), "vout": coin.vout, "sequence": RBF_SEQUENCE}))
        .collect();
    let prevtxs: Vec<Value> = inputs
        .iter()
        .map(|coin| {
            json!({
                "txid": coin.txid.to_string(),
                "vout": coin.vout,
                "scriptPubKey": coin.script_hex,
                "amount": Amount::from_sat(coin.value).to_btc(),
            })
        })
        .collect();
    let unsigned: String = tester.node_client().call(
        "createrawtransaction",
        &[
            json!(raw_inputs),
            json!({addr.to_string(): Amount::from_sat(value).to_btc()}),
        ],
    )?;
    let signed: Value = tester.node_client().call(
        "signrawtransactionwithwallet",
        &[json!(unsigned), json!(prevtxs)],
    )?;
    assert_eq!(signed["complete"].as_bool(), Some(true), "{}", signed);
    let hex = signed["hex"].as_str().expect("signed hex").to_string();
    let tx: bitcoin::Transaction =
        bitcoin::consensus::encode::deserialize_hex(&hex).expect("valid signed tx");
    let txid = tx.compute_txid();
    Ok(Spend {
        txid,
        hex,
        out: Coin {
            txid,
            vout: 0,
            value,
            script_hex: addr.script_pubkey().to_hex_string(),
        },
        addr,
    })
}

/// Submit straight to bitcoind, bypassing electrs.
fn node_broadcast(tester: &TestRunner, spend: &Spend) -> Result<()> {
    let txid: Txid = tester
        .node_client()
        .call("sendrawtransaction", &[json!(spend.hex)])?;
    assert_eq!(txid, spend.txid);
    Ok(())
}

fn rest_broadcast(rest_addr: net::SocketAddr, spend: &Spend) -> Result<()> {
    let response = ureq::post(&format!("http://{}/tx", rest_addr)).send(&spend.hex)?;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.into_body().read_to_string()?.trim(),
        spend.txid.to_string()
    );
    Ok(())
}

fn status(rest_addr: net::SocketAddr, path: &str) -> Result<u16> {
    Ok(ureq::get(&format!("http://{}{}", rest_addr, path))
        .config()
        .http_status_as_error(false)
        .build()
        .call()?
        .status()
        .as_u16())
}

fn get_json(rest_addr: net::SocketAddr, path: &str) -> Result<Value> {
    Ok(ureq::get(&format!("http://{}{}", rest_addr, path))
        .call()?
        .into_body()
        .read_json()?)
}

fn history_txids(rest_addr: net::SocketAddr, addr: &Address) -> Result<Vec<String>> {
    let txs = get_json(rest_addr, &format!("/address/{}/txs", addr))?;
    Ok(txs
        .as_array()
        .expect("history array")
        .iter()
        .map(|tx| tx["txid"].as_str().expect("txid").to_string())
        .collect())
}

fn utxo_count(rest_addr: net::SocketAddr, addr: &Address) -> Result<usize> {
    let utxos = get_json(rest_addr, &format!("/address/{}/utxo", addr))?;
    Ok(utxos.as_array().expect("utxo array").len())
}

fn assert_spent_by(rest_addr: net::SocketAddr, coin: &Coin, spender: &Txid) -> Result<()> {
    let outspend = get_json(
        rest_addr,
        &format!("/tx/{}/outspend/{}", coin.txid, coin.vout),
    )?;
    assert_eq!(outspend["spent"].as_bool(), Some(true), "{}", outspend);
    assert_eq!(
        outspend["txid"].as_str(),
        Some(spender.to_string().as_str())
    );
    Ok(())
}

/// The transaction and every index it touched are gone: lookup, its output address history and
/// UTXOs.
fn assert_gone(rest_addr: net::SocketAddr, spend: &Spend) -> Result<()> {
    assert_eq!(status(rest_addr, &format!("/tx/{}", spend.txid))?, 404);
    assert!(history_txids(rest_addr, &spend.addr)?.is_empty());
    assert_eq!(utxo_count(rest_addr, &spend.addr)?, 0);
    Ok(())
}

fn assert_unconfirmed(rest_addr: net::SocketAddr, spend: &Spend) -> Result<()> {
    let tx = get_json(rest_addr, &format!("/tx/{}", spend.txid))?;
    assert_eq!(tx["status"]["confirmed"].as_bool(), Some(false));
    assert!(history_txids(rest_addr, &spend.addr)?.contains(&spend.txid.to_string()));
    Ok(())
}

fn tip(tester: &TestRunner) -> Result<electrs::chain::BlockHash> {
    tester.get_best_block_hash()
}

fn fetch_snapshot(tester: &TestRunner) -> Result<electrs::new_index::MempoolSnapshot> {
    match Mempool::fetch_snapshot(tester.mempool(), tester.daemon(), &tip(tester)?)? {
        SnapshotFetch::Ready(snapshot) => Ok(snapshot),
        SnapshotFetch::Done(status) => panic!("expected a snapshot to apply, got {:?}", status),
    }
}

#[test]
fn test_broadcast_replacement_evicts_descendants() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, coin_addr) = confirmed_coin(&mut tester)?;

    let a = spend(&tester, &[&coin], 1_000)?;
    let child = spend(&tester, &[&a.out], 1_000)?;
    let grandchild = spend(&tester, &[&child.out], 1_000)?;
    for tx in [&a, &child, &grandchild] {
        node_broadcast(&tester, tx)?;
    }
    tester.sync()?;
    assert_unconfirmed(rest_addr, &grandchild)?;

    // B replaces A, which evicts A's whole descendant chain. electrs must do the same as part
    // of the broadcast request, before any periodic sync.
    let b = spend(&tester, &[&coin], 50_000)?;
    rest_broadcast(rest_addr, &b)?;

    for replaced in [&a, &child, &grandchild] {
        assert_gone(rest_addr, replaced)?;
    }
    assert_unconfirmed(rest_addr, &b)?;
    assert_eq!(utxo_count(rest_addr, &b.addr)?, 1);
    assert_spent_by(rest_addr, &coin, &b.txid)?;
    let funding_history = history_txids(rest_addr, &coin_addr)?;
    assert!(funding_history.contains(&b.txid.to_string()));
    assert!(!funding_history.contains(&a.txid.to_string()));

    // A periodic sync agrees with the reconciled view.
    tester.sync()?;
    assert_unconfirmed(rest_addr, &b)?;
    assert_spent_by(rest_addr, &coin, &b.txid)?;

    tester.mine()?;
    let tx = get_json(rest_addr, &format!("/tx/{}", b.txid))?;
    assert_eq!(tx["status"]["confirmed"].as_bool(), Some(true));

    rest_handle.stop();
    Ok(())
}

#[test]
fn test_package_replacement_evicts_parent_and_child() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, _) = confirmed_coin(&mut tester)?;

    let parent1 = spend(&tester, &[&coin], 1_000)?;
    let child1 = spend(&tester, &[&parent1.out], 1_000)?;
    node_broadcast(&tester, &parent1)?;
    node_broadcast(&tester, &child1)?;
    tester.sync()?;
    assert_unconfirmed(rest_addr, &child1)?;

    let parent2 = spend(&tester, &[&coin], 50_000)?;
    let child2 = spend(&tester, &[&parent2.out], 1_000)?;
    let response = ureq::post(&format!("http://{}/txs/package", rest_addr))
        .send_json([&parent2.hex, &child2.hex])?;
    assert_eq!(response.status(), 200);
    let result: Value = response.into_body().read_json()?;
    assert_eq!(
        result["package_msg"].as_str(),
        Some("success"),
        "{}",
        result
    );

    assert_gone(rest_addr, &parent1)?;
    assert_gone(rest_addr, &child1)?;
    assert_unconfirmed(rest_addr, &parent2)?;
    assert_unconfirmed(rest_addr, &child2)?;
    assert_spent_by(rest_addr, &coin, &parent2.txid)?;
    assert_spent_by(rest_addr, &parent2.out, &child2.txid)?;

    tester.sync()?;
    assert_unconfirmed(rest_addr, &parent2)?;
    assert_unconfirmed(rest_addr, &child2)?;

    rest_handle.stop();
    Ok(())
}

#[test]
fn test_unindexable_replacement_leaves_view_untouched() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, _) = confirmed_coin(&mut tester)?;

    let a = spend(&tester, &[&coin], 1_000)?;
    node_broadcast(&tester, &a)?;
    tester.sync()?;

    // `other` is confirmed in a block electrs has not indexed, so B, which replaces A and spends
    // `other`, cannot have its prevouts resolved locally. (BIP125 forbids a replacement from
    // adding unconfirmed inputs, hence a confirmed one.) The broadcast still succeeds because
    // bitcoind took it, but electrs must not evict A without indexing B.
    let other = unindexed_confirmed_coin(&tester)?;
    let b = spend(&tester, &[&coin, &other], 50_000)?;
    rest_broadcast(rest_addr, &b)?;

    assert_unconfirmed(rest_addr, &a)?;
    assert_spent_by(rest_addr, &coin, &a.txid)?;
    assert_eq!(status(rest_addr, &format!("/tx/{}", b.txid))?, 404);

    // The next sync indexes the new block and converges on bitcoind's view.
    tester.sync()?;
    assert_gone(rest_addr, &a)?;
    assert_unconfirmed(rest_addr, &b)?;
    assert_spent_by(rest_addr, &coin, &b.txid)?;
    assert_spent_by(rest_addr, &other, &b.txid)?;

    rest_handle.stop();
    Ok(())
}

#[test]
fn test_sync_evicts_before_fetching() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, _) = confirmed_coin(&mut tester)?;

    let a = spend(&tester, &[&coin], 1_000)?;
    let child = spend(&tester, &[&a.out], 1_000)?;
    node_broadcast(&tester, &a)?;
    node_broadcast(&tester, &child)?;
    tester.sync()?;

    // bitcoind replaces A. A sync evicts A and its child as soon as it has diffed the txid
    // lists, so they are gone even when the fetch of B ends with TipMoved.
    let b = spend(&tester, &[&coin], 50_000)?;
    node_broadcast(&tester, &b)?;
    let stale_tip = tester.get_block_hash(0)?;
    assert!(matches!(
        Mempool::fetch_snapshot(tester.mempool(), tester.daemon(), &stale_tip)?,
        SnapshotFetch::Done(MempoolSyncStatus::TipMoved)
    ));
    assert_gone(rest_addr, &a)?;
    assert_gone(rest_addr, &child)?;

    // B arrives through electrs between a snapshot that fetched it and its apply. Applying
    // the stale snapshot must not index B twice.
    let snapshot = fetch_snapshot(&tester)?;
    rest_broadcast(rest_addr, &b)?;
    assert_unconfirmed(rest_addr, &b)?;
    assert_eq!(
        Mempool::apply(tester.mempool(), snapshot),
        MempoolSyncStatus::Synced
    );
    assert_unconfirmed(rest_addr, &b)?;
    assert_eq!(history_txids(rest_addr, &b.addr)?, vec![b.txid.to_string()]);
    assert_spent_by(rest_addr, &coin, &b.txid)?;

    tester.sync()?;
    assert_unconfirmed(rest_addr, &b)?;

    rest_handle.stop();
    Ok(())
}

#[test]
fn test_stale_sync_defers_children_of_replaced_parents() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, _) = confirmed_coin(&mut tester)?;

    let parent = spend(&tester, &[&coin], 1_000)?;
    node_broadcast(&tester, &parent)?;
    tester.sync()?;

    // The parent's child reaches bitcoind without electrs, and a sync snapshot fetches it...
    let child = spend(&tester, &[&parent.out], 1_000)?;
    node_broadcast(&tester, &child)?;
    let snapshot = fetch_snapshot(&tester)?;

    // ...then B replaces the parent through electrs before the snapshot applies.
    let b = spend(&tester, &[&coin], 50_000)?;
    rest_broadcast(rest_addr, &b)?;
    assert_gone(rest_addr, &parent)?;

    // The child's parent is missing because of a newer local write, not an indexing failure,
    // so the child is deferred without counting a failed sync.
    let failures = tester.counter_value("mempool_sync_failed_to_index");
    assert_eq!(
        Mempool::apply(tester.mempool(), snapshot),
        MempoolSyncStatus::Synced
    );
    assert_eq!(
        tester.counter_value("mempool_sync_failed_to_index"),
        failures
    );
    assert_gone(rest_addr, &child)?;
    assert_unconfirmed(rest_addr, &b)?;

    tester.sync()?;
    assert_gone(rest_addr, &child)?;
    assert_unconfirmed(rest_addr, &b)?;

    rest_handle.stop();
    Ok(())
}

#[test]
fn test_stale_sync_defers_fetched_conflicts() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let (coin, _) = confirmed_coin(&mut tester)?;

    // A and its child reach bitcoind without electrs, and a sync snapshot fetches both...
    let a = spend(&tester, &[&coin], 1_000)?;
    let child = spend(&tester, &[&a.out], 1_000)?;
    node_broadcast(&tester, &a)?;
    node_broadcast(&tester, &child)?;
    let snapshot = fetch_snapshot(&tester)?;

    // ...then B replaces A through electrs before the snapshot applies.
    let b = spend(&tester, &[&coin], 50_000)?;
    rest_broadcast(rest_addr, &b)?;
    assert_unconfirmed(rest_addr, &b)?;

    // The snapshot predates B, so its copy of A (and A's child) must not be indexed next to it.
    assert_eq!(
        Mempool::apply(tester.mempool(), snapshot),
        MempoolSyncStatus::Synced
    );
    assert_gone(rest_addr, &a)?;
    assert_gone(rest_addr, &child)?;
    assert_unconfirmed(rest_addr, &b)?;
    assert_spent_by(rest_addr, &coin, &b.txid)?;

    tester.sync()?;
    assert_gone(rest_addr, &a)?;
    assert_unconfirmed(rest_addr, &b)?;

    rest_handle.stop();
    Ok(())
}
