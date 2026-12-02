//! Replacement reconciliation of the Liquid mempool asset indexes (issue #236).
//!
//! A submitted replacement must evict the replaced transaction from `asset_history` (issuance
//! and burn entries) and `asset_issuance` too, not only from the scripthash indexes.
#![cfg(feature = "liquid")]

use std::net;

use elementsd::bitcoincore_rpc::RpcApi;
use serde_json::{json, Value};

pub mod common;

use common::{Result, TestRunner};

const RBF_SEQUENCE: u32 = 0xffff_fffd;

const COIN_SAT: u64 = 1_000_000;
const BURN_SAT: u64 = 10_000;
const FEE_A_SAT: u64 = 2_000;
const FEE_B_SAT: u64 = 50_000;

fn btc(sat: u64) -> Value {
    json!(sat as f64 / 100_000_000.0)
}

fn rpc(tester: &TestRunner, method: &str, args: &[Value]) -> Result<Value> {
    Ok(tester.node_client().call::<Value>(method, args)?)
}

fn unconfidential_address(tester: &TestRunner) -> Result<String> {
    let (_, uc_addr) = tester.ct_newaddress()?;
    Ok(uc_addr.to_string())
}

struct Coin {
    txid: String,
    vout: u64,
    script_hex: String,
}

/// An explicit (unblinded) confirmed L-BTC output owned by the wallet, so transactions spending
/// it need no blinding.
fn explicit_coin(tester: &mut TestRunner) -> Result<Coin> {
    let addr = unconfidential_address(tester)?;
    let txid = rpc(tester, "sendtoaddress", &[json!(addr), btc(COIN_SAT)])?;
    let txid = txid.as_str().expect("txid").to_string();
    let hex = rpc(tester, "gettransaction", &[json!(txid)])?["hex"].clone();
    let decoded = rpc(tester, "decoderawtransaction", &[hex])?;
    tester.mine()?;
    let (vout, out) = decoded["vout"]
        .as_array()
        .expect("vouts")
        .iter()
        .enumerate()
        .find(|(_, out)| out["scriptPubKey"]["address"].as_str() == Some(addr.as_str()))
        .expect("output to the new address");
    assert_eq!(
        out["value"].as_f64(),
        btc(COIN_SAT).as_f64(),
        "explicit output"
    );
    Ok(Coin {
        txid,
        vout: vout as u64,
        script_hex: out["scriptPubKey"]["hex"].as_str().unwrap().to_string(),
    })
}

struct Signed {
    txid: String,
    hex: String,
}

fn sign(tester: &TestRunner, coin: &Coin, unsigned: &str) -> Result<Signed> {
    let prevtxs = json!([{
        "txid": coin.txid,
        "vout": coin.vout,
        "scriptPubKey": coin.script_hex,
        "amount": btc(COIN_SAT),
    }]);
    let signed = rpc(
        tester,
        "signrawtransactionwithwallet",
        &[json!(unsigned), prevtxs],
    )?;
    assert_eq!(signed["complete"].as_bool(), Some(true), "{}", signed);
    let hex = signed["hex"].as_str().unwrap().to_string();
    let decoded = rpc(tester, "decoderawtransaction", &[json!(hex)])?;
    Ok(Signed {
        txid: decoded["txid"].as_str().unwrap().to_string(),
        hex,
    })
}

fn create(tester: &TestRunner, coin: &Coin, outputs: Value) -> Result<String> {
    let inputs = json!([{"txid": coin.txid, "vout": coin.vout, "sequence": RBF_SEQUENCE}]);
    Ok(rpc(tester, "createrawtransaction", &[inputs, outputs])?
        .as_str()
        .expect("raw hex")
        .to_string())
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

fn asset_mempool_txids(rest_addr: net::SocketAddr, asset_id: &str) -> Result<Vec<String>> {
    let txs = get_json(rest_addr, &format!("/asset/{}/txs/mempool", asset_id))?;
    Ok(txs
        .as_array()
        .expect("asset history array")
        .iter()
        .map(|tx| tx["txid"].as_str().expect("txid").to_string())
        .collect())
}

#[test]
fn test_liquid_replacement_evicts_asset_indexes() -> Result<()> {
    let (rest_handle, rest_addr, mut tester) = common::init_rest_tester().unwrap();
    let policy_asset = rpc(&tester, "dumpassetlabels", &[])?["bitcoin"]
        .as_str()
        .expect("policy asset id")
        .to_string();
    let coin = explicit_coin(&mut tester)?;

    // A issues a new asset and burns some L-BTC: it lands in asset_issuance, in the new
    // asset's history (issuance) and in the policy asset's history (burn).
    let change = COIN_SAT - BURN_SAT - FEE_A_SAT;
    let unsigned = create(
        &tester,
        &coin,
        json!([
            {unconfidential_address(&tester)?: btc(change)},
            {"burn": btc(BURN_SAT)},
            {"fee": btc(FEE_A_SAT)},
        ]),
    )?;
    let issued = rpc(
        &tester,
        "rawissueasset",
        &[
            json!(unsigned),
            json!([{
                "asset_amount": 10,
                "asset_address": unconfidential_address(&tester)?,
                "blind": false,
            }]),
        ],
    )?;
    let issued = &issued[0];
    let asset_id = issued["asset"].as_str().expect("asset id").to_string();
    let a = sign(
        &tester,
        &coin,
        issued["hex"].as_str().expect("issuance hex"),
    )?;
    rpc(&tester, "sendrawtransaction", &[json!(a.hex)])?;
    tester.sync()?;

    assert_eq!(status(rest_addr, &format!("/asset/{}", asset_id))?, 200);
    assert_eq!(
        asset_mempool_txids(rest_addr, &asset_id)?,
        vec![a.txid.clone()]
    );
    assert!(asset_mempool_txids(rest_addr, &policy_asset)?.contains(&a.txid));

    // B spends the same coin with no issuance or burn and replaces A through electrs.
    let unsigned = create(
        &tester,
        &coin,
        json!([
            {unconfidential_address(&tester)?: btc(COIN_SAT - FEE_B_SAT)},
            {"fee": btc(FEE_B_SAT)},
        ]),
    )?;
    let b = sign(&tester, &coin, &unsigned)?;
    let response = ureq::post(&format!("http://{}/tx", rest_addr)).send(&b.hex)?;
    assert_eq!(response.status(), 200);
    assert_eq!(response.into_body().read_to_string()?.trim(), b.txid);

    let assert_reconciled = || -> Result<()> {
        assert_eq!(status(rest_addr, &format!("/tx/{}", a.txid))?, 404);
        assert_eq!(status(rest_addr, &format!("/tx/{}", b.txid))?, 200);
        assert_eq!(status(rest_addr, &format!("/asset/{}", asset_id))?, 404);
        assert!(!asset_mempool_txids(rest_addr, &policy_asset)?.contains(&a.txid));
        let outspend = get_json(
            rest_addr,
            &format!("/tx/{}/outspend/{}", coin.txid, coin.vout),
        )?;
        assert_eq!(outspend["txid"].as_str(), Some(b.txid.as_str()));
        Ok(())
    };
    assert_reconciled()?;

    // A periodic sync agrees with the reconciled view.
    tester.sync()?;
    assert_reconciled()?;

    rest_handle.stop();
    Ok(())
}
