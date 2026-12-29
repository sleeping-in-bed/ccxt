//! Offline Binance portfolio margin tests. No socket or live account is needed.
#![cfg(feature = "binance")]

use std::time::Duration;

use ccxt_pro::{pro::ws_client, serde_json::json, Binance, ExchangeBase, ExchangeRuntime, Value};
use tokio::time::timeout;

const SYMBOL: &str = "BTC/USDT:USDT";

fn risk(amount: &str) -> ccxt_pro::serde_json::Value {
    json!([{
        "symbol": "BTCUSDT", "positionSide":"BOTH", "positionAmt": amount,
        "entryPrice": "40000", "markPrice": "41000", "notional": "-41000",
        "updateTime": 1700000000000_i64, "leverage": "10", "marginType":"cross"
    }])
}

fn event(amount: &str, time: i64) -> Value {
    json!({
        "e":"ACCOUNT_UPDATE", "fs":"UM", "E":time, "T":time,
        "a":{"m":"ORDER","B":[],"P":[{
            "s":"BTCUSDT", "pa":amount, "ps":"BOTH", "ep":"40000",
            "up":"0", "cr":"0", "mt":"cross", "iw":"0", "ma":"USDT"
        }]}
    })
    .into()
}

fn fixture(key: &str, automatic: bool) -> (Binance, String, ws_client::SocketScope) {
    let mut cfg = json!({
        "enableRateLimit":false,
        "apiKey":"offline-only","secret":"offline-only",
        "urls":{"api":{"ws":{"papi":"wss://offline.invalid/pm"}}},
        "options":{
            "defaultType":"swap", "defaultSubType":"linear",
            "linear":{"listenKey":key,"lastAuthenticatedTime":4102444800000_i64}
        }
    });
    if !automatic {
        cfg["options"]["watchPositions"] = json!({
            "fetchPositionsSnapshot":false, "awaitPositionsSnapshot":false
        });
    }
    let mut ex = Binance::new(Value::from(cfg));
    ex.set_markets(
        json!([{
            "id":"BTCUSDT","symbol":SYMBOL, "base":"BTC","quote":"USDT",
            "settle":"USDT", "type":"swap","contract":true,"swap":true,
            "contractSize":1,"linear":true,"inverse":false,"spot":false,
            "precision":{"amount":0.001,"price":0.1}
        }])
        .into(),
        &[],
    );
    ex.mock_response_by_url = json!({"leverageBracket": [], "positionRisk":risk("-1")}).into();
    let url = ex.get_private_ws_url(Some("papi".into()), Some(key.into()));
    assert!(url.starts_with("wss://offline.invalid/"));
    let scope = ex.internals.position_sockets.scope();
    scope.with(|| ws_client::mock_setup(&url));
    (ex, url, scope)
}

const WAIT: Duration = Duration::from_secs(2);

fn params() -> Value {
    json!({"portfolioMargin":true, "type":"swap", "subType":"linear"}).into()
}

async fn watch(ex: &mut Binance) -> Value {
    let params = params();
    ex.call_dynamic(
        "watch_positions",
        &[Value::Null, Value::Null, Value::Null, params],
    )
    .await
}

async fn next(ex: &mut Binance) -> Value {
    timeout(WAIT, watch(ex))
        .await
        .expect("watch_positions stalled")
}

async fn quiet(ex: &mut Binance) {
    assert!(timeout(Duration::from_millis(100), watch(ex))
        .await
        .is_err());
}

fn check(result: Value, amount: f64) {
    let rows = result.as_array().expect("position list");
    assert_eq!(rows.len(), 1, "unexpected watch result: {result:?}");
    assert_eq!(rows[0].at("symbol").as_str(), Some(SYMBOL));
    assert_eq!(rows[0].at("contracts").as_f64(), Some(amount));
}

#[tokio::test]
async fn snapshot_then_deltas() {
    let (mut ex, url, scope) = fixture("default", true);
    let first = next(&mut ex).await;
    check(first, 1.);
    assert!(ex
        .last_request_url
        .as_str()
        .unwrap()
        .contains("/papi/v1/um/positionRisk"));
    quiet(&mut ex).await;
    scope.with(|| ws_client::mock_inject(&url, event("-2", 1700000010000)));
    check(next(&mut ex).await, 2.);
    scope.with(|| ws_client::mock_inject(&url, event("0", 1700000020000)));
    check(next(&mut ex).await, 0.);
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn buffered_update_follows_initial_snapshot() {
    let (mut ex, url, scope) = fixture("buffered", true);
    scope.with(|| ws_client::mock_inject(&url, event("-2", 1700000010000)));
    check(next(&mut ex).await, 1.);
    check(next(&mut ex).await, 2.);
    quiet(&mut ex).await;
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn manual_snapshot() {
    let (mut ex, url, scope) = fixture("manual", false);
    quiet(&mut ex).await;
    scope.with(|| ws_client::mock_inject(&url, event("-2", 1700000010000)));
    check(next(&mut ex).await, 2.);
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn failed_snapshot_retries_on_next_watch() {
    let (mut ex, url, scope) = fixture("retry", true);
    // Fail the first REST request at signing, before any response is returned.
    let key = ex.apiKey.take();
    let result = timeout(WAIT, ex.watch_positions(None, None, None, params()))
        .await
        .unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("AuthenticationError"));
    assert!(!ex.positionsByType.contains_key("linear"));
    ex.apiKey = key;
    check(next(&mut ex).await, 1.);
    quiet(&mut ex).await;
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn reconnect_discards_late_snapshot_even_with_same_url() {
    let (mut ex, url, scope) = fixture("reconnect", true);
    check(next(&mut ex).await, 1.);
    let old = scope.with(|| ws_client::ClientHandle::from_value(&ws_client::client_value(&url)));
    scope.with(|| ws_client::drop_client(&url));
    scope.with(|| ws_client::mock_setup(&url));
    ex.mock_response_by_url = json!({"positionRisk":risk("-3")}).into();
    check(next(&mut ex).await, 3.);
    // Complete an old callback after the replacement connection has loaded.
    ex.mock_response_by_url = json!({"positionRisk":risk("-1")}).into();
    scope
        .run(ex.load_positions_snapshot(
            old,
            "linear:fetchPositionsSnapshot".into(),
            "linear".into(),
            true,
        ))
        .await;
    assert_eq!(
        ex.positionsByType["linear"].row(0).at("contracts").as_f64(),
        Some(3.)
    );
    quiet(&mut ex).await;
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn reconnect_between_queue_and_watch_does_not_strand_the_waiter() {
    let (mut ex, url, scope) = fixture("before-drive", true);
    let client = scope.with(|| ws_client::ClientHandle::from_value(&ws_client::client_value(&url)));
    scope.with(|| ex.set_positions_cache(client, "linear".into(), None, true));
    scope.with(|| ws_client::drop_client(&url));
    scope.with(|| ws_client::mock_setup(&url));
    // Resume the waiting half of watch_positions on the replacement socket.
    let waiter = ex.watch(
        url.as_str(),
        "linear:fetchPositionsSnapshot",
        Value::Null,
        "linear",
        Value::Null,
    );
    let result = timeout(
        Duration::from_millis(300),
        ccxt_pro::runtime::call_typed(scope.run(waiter)),
    )
    .await
    .expect("missing snapshot producer");
    assert!(result.unwrap_err().to_string().contains("NetworkError"));
    check(next(&mut ex).await, 1.);
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn fresh_empty_snapshot_clears_closed_positions() {
    let (mut ex, url, scope) = fixture("closed", true);
    check(next(&mut ex).await, 1.);
    scope.with(|| ws_client::drop_client(&url));
    scope.with(|| ws_client::mock_setup(&url));
    ex.mock_response_by_url = json!({"positionRisk":[]}).into();
    assert_eq!(next(&mut ex).await.as_array().unwrap().len(), 0);
    assert_eq!(ex.positionsByType["linear"].size(), 0);
    quiet(&mut ex).await;
    scope.with(|| ws_client::drop_client(&url));
}

#[tokio::test]
async fn same_endpoint_different_accounts() {
    let (mut a, url, sa) = fixture("shared", true);
    let (mut b, same_url, sb) = fixture("shared", true);
    assert_eq!(url, same_url);
    b.apiKey = Some("second-offline-account".into());
    b.mock_response_by_url = json!({"leverageBracket": [], "positionRisk":risk("-9")}).into();
    let (first, second) = tokio::join!(next(&mut a), next(&mut b));
    check(first, 1.);
    check(second, 9.);
    tokio::join!(quiet(&mut a), quiet(&mut b));
    sa.with(|| ws_client::drop_client(&url));
    sb.with(|| ws_client::mock_inject(&url, event("-8", 1700000010000)));
    check(next(&mut b).await, 8.);
    sa.with(|| ws_client::mock_setup(&url));
    check(next(&mut a).await, 1.);
    sb.with(|| ws_client::mock_inject(&url, event("-7", 1700000020000)));
    check(next(&mut b).await, 7.);
}

// Run separately so process CPU and peak RSS can be measured without co-runners.
#[tokio::test]
#[ignore = "opt-in idle benchmark; set CCXT_POSITION_MODE=default or manual"]
async fn idle_benchmark() {
    let mode = std::env::var("CCXT_POSITION_MODE").unwrap();
    assert!(matches!(mode.as_str(), "default" | "manual"));
    let automatic = mode == "default";
    let (mut ex, url, scope) = fixture("idle", automatic);
    let mut returns = 0;
    let mut invalid = 0;
    let start = std::time::Instant::now();
    let duration = Duration::from_secs(1);
    while let Some(remaining) = duration.checked_sub(start.elapsed()) {
        let Ok(value) = timeout(remaining, watch(&mut ex)).await else {
            break;
        };
        returns += 1;
        if !matches!(value.as_array(), Some(rows) if rows.len()==1 && rows[0].at("symbol").as_str()==Some(SYMBOL))
        {
            invalid += 1;
        }
    }
    scope.with(|| ws_client::drop_client(&url));
    println!(
        "mode={mode} elapsed={:?} returns={returns} invalid={invalid}",
        start.elapsed()
    );
    assert_eq!((returns, invalid), (i32::from(automatic), 0));
}
