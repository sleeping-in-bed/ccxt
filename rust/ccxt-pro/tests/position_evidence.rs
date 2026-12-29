//! Offline replay through the same fetch_positions / watch_positions dispatch
//! used by the gateway. Only HTTP and socket transports are mocked.
#![cfg(any(feature = "hyperliquid", feature = "kucoinfutures"))]
use ccxt_pro::{
    pro::ws_client,
    serde_json::{json, Value as Json},
    ExchangeBase, Value,
};
use tokio::time::{timeout, Duration};
const NOW: i64 = 1_770_117_071_740;
fn market(ex: &mut impl ExchangeBase, id: &str, quote: &str) {
    let symbol = format!("BTC/{quote}:{quote}");
    ex.set_markets(json!([{"id":id,"symbol":symbol,"base":"BTC","quote":quote,"settle":quote,"type":"swap","linear":true,"swap":true,
        "contract":true,"contractSize":1,"inverse":false,"spot":false,"precision":{"amount":0.001,"price":0.1}}]).into(),&[]);
    ex.newUpdates = Value::Bool(true);
    ex.mock_response = json!({}).into();
}
async fn rest(ex: &mut impl ExchangeBase, response: Json) -> Value {
    ex.mock_response = response.into();
    ex.call_dynamic("fetch_positions", &[Value::Null, json!({}).into()])
        .await
}
async fn watch(ex: &mut impl ExchangeBase) -> Value {
    timeout(
        Duration::from_secs(3),
        ex.call_dynamic(
            "watch_positions",
            &[Value::Null, Value::Null, Value::Null, json!({}).into()],
        ),
    )
    .await
    .expect("mock frame was not delivered")
}
fn only(rows: &Value) -> &Value {
    let rows = rows.as_array().expect("positions array");
    assert_eq!(rows.len(), 1);
    &rows[0]
}

#[cfg(feature = "hyperliquid")]
mod hyperliquid {
    use super::*;
    fn cfg(url: &str) -> Value {
        json!({"walletAddress":format!("0x{}","11".repeat(20)),"enableRateLimit":false,"urls":{"api":{"ws":{"public":url}}}}).into()
    }
    fn state(time: Json) -> Json {
        json!({"time":time,"assetPositions":[{"type":"oneWay","position":{
            "coin":"BTC","szi":"-2","entryPx":"40000","positionValue":"82000","marginUsed":"8200",
            "unrealizedPnl":"-2000","leverage":{"type":"cross","value":10},"timestamp":1234,"time":5555}}]})
    }
    fn check(rows: &Value, time: Option<i64>) {
        let row = only(rows);
        assert_eq!(row.at("symbol").as_str(), Some("BTC/USDC:USDC"));
        assert_eq!(row.at("contracts").as_f64(), Some(2.0));
        assert_eq!(row.at("side").as_str(), Some("short"));
        assert_eq!(
            row.at("info").at("position").at("time").as_i64(),
            Some(5555)
        );
        assert_eq!(row.at("lastUpdateTimestamp").as_i64(), time);
    }
    #[tokio::test]
    async fn rest_uses_account_time_only() {
        let mut ex = ccxt_pro::exchanges::Hyperliquid::new(cfg("wss://offline.invalid/hl-rest"));
        market(&mut ex, "BTC/USDC:USDC", "USDC");
        for (raw, want) in [
            (json!(NOW), Some(NOW)),
            (json!(NOW.to_string()), Some(NOW)),
            (Json::Null, None),
            (json!(0), None),
            (json!(-1), None),
            (json!(1770117071740.5), None),
            (json!("bad"), None),
        ] {
            check(&rest(&mut ex, state(raw)).await, want);
        }
        let empty = rest(&mut ex, json!({"time":NOW,"assetPositions":[]})).await;
        assert!(empty.as_array().unwrap().is_empty());
    }
    #[tokio::test]
    async fn stream_uses_each_account_snapshot_time() {
        let url = "wss://offline.invalid/hl";
        let mut ex = ccxt_pro::Hyperliquid::new(cfg(url));
        market(&mut ex, "BTC/USDC:USDC", "USDC");
        ws_client::mock_setup(url);
        for (raw, want) in [
            (json!(NOW), Some(NOW)),
            (json!(NOW + 1), Some(NOW + 1)),
            (Json::Null, None),
        ] {
            ws_client::mock_inject(
                url,
                json!({"channel":"clearinghouseState","data":{"clearinghouseState":state(raw)}})
                    .into(),
            );
            check(&watch(&mut ex).await, want);
        }
        ws_client::drop_client(url);
    }
}

#[cfg(feature = "kucoinfutures")]
mod kucoin {
    use super::*;
    const WS: &str = "wss://offline.invalid/kc";
    const URL: &str = "wss://offline.invalid/kc?token=test";
    fn cfg() -> Value {
        json!({"enableRateLimit":false,"apiKey":"offline","secret":"offline","password":"offline",
            "urls":{"api":{"ws":{"private":WS}}},"options":{"defaultType":"swap","uta":false,"utaToken":"test",
            "utaTokenLastUpdate":4102444800000_i64,"watchPositions":{"fetchPositionsSnapshot":false,"awaitPositionsSnapshot":false}}}).into()
    }
    fn client() -> ccxt_pro::Kucoinfutures {
        let mut ex = ccxt_pro::Kucoinfutures::new(cfg());
        market(&mut ex, "XBTUSDTM", "USDT");
        ex.internals
            .position_sockets
            .scope()
            .with(|| ws_client::mock_setup(URL));
        ex
    }
    async fn frame(ex: &mut ccxt_pro::Kucoinfutures, data: Json) -> Value {
        ex.internals.position_sockets.scope().with(|| {
            ws_client::mock_inject(URL, json!({"T":"positionAll.FUTURES","d":data}).into())
        });
        only(&watch(ex).await).clone()
    }
    fn change(id: &str, q: &str) -> Json {
        json!({"s":"XBTUSDTM","pi":id,"q":q,"U":format!("{NOW}000000"),"O":"1770000000000000000","eP":"40000","mM":"CROSS"})
    }
    #[tokio::test]
    async fn explicit_side_can_close_a_long_but_missing_mode_stays_unknown() {
        let mut ex = client();
        let mut first = change("A", "2");
        first["positionSide"] = json!("LONG");
        let row = frame(&mut ex, first).await;
        assert_eq!(row.at("info").at("positionSide").as_str(), Some("LONG"));
        assert_eq!(row.at("hedged").as_bool(), Some(true));
        assert_eq!(row.at("lastUpdateTimestamp").as_i64(), Some(NOW));
        let row = frame(&mut ex, change("A", "-1")).await;
        assert_eq!(row.at("hedged").as_bool(), None);
        assert!(matches!(row.at("info").at("positionSide"), Value::Null));
        let mut closed = change("A", "0");
        closed["positionSide"] = json!("LONG");
        let row = frame(&mut ex, closed).await;
        assert_eq!(row.at("side").as_str(), Some("long"));
        let mut net = change("B", "-1");
        net["positionSide"] = json!("BOTH");
        let row = frame(&mut ex, net).await;
        assert_eq!(row.at("hedged").as_bool(), Some(false));
        assert_eq!(row.at("side").as_str(), Some("short"));
    }
    #[tokio::test]
    async fn unified_margin_and_side_are_not_mode_evidence() {
        let mut ex = client();
        for q in ["2", "-2", "0"] {
            let mut data = change("U", q);
            data["positionSide"] = json!("invalid");
            ex.internals.position_sockets.scope().with(|| {
                ws_client::mock_inject(URL, json!({"T":"positionAll.UNIFIED","d":data}).into())
            });
            let rows = watch(&mut ex).await;
            let row = only(&rows);
            assert_eq!(row.at("hedged").as_bool(), None);
            assert_eq!(row.at("lastUpdateTimestamp").as_i64(), Some(NOW));
        }
    }

    #[tokio::test]
    async fn compact_push_cannot_borrow_another_positions_evidence() {
        let mut ex = client();
        let _ = frame(&mut ex, change("A", "2")).await;
        let partial = json!({"s":"XBTUSDTM","pi":"B","q":"0","mM":"ISOLATED"});
        let row = frame(&mut ex, partial).await;
        assert_eq!(row.at("id").as_str(), Some("B"));
        assert_eq!(row.at("entryPrice").as_f64(), None);
        assert_eq!(row.at("lastUpdateTimestamp").as_i64(), None);
        assert_eq!(row.at("hedged").as_bool(), None);
        assert_eq!(row.at("side").as_str(), None);
    }
    #[tokio::test]
    async fn classic_subscription_uses_the_futures_channel() {
        let mut ex = client();
        let _ = frame(&mut ex, change("A", "2")).await;
        let sent = ex
            .internals
            .position_sockets
            .scope()
            .with(|| ws_client::mock_sent_messages(URL));
        assert!(sent
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m.at("channel").as_str() == Some("positionAll")
                && m.at("tradeType").as_str() == Some("FUTURES")));
    }
    #[tokio::test]
    async fn classic_rest_retains_the_leg_and_snapshot_time() {
        let mut ex = ccxt_pro::exchanges::Kucoinfutures::new(cfg());
        market(&mut ex, "XBTUSDTM", "USDT");
        let rows = rest(
            &mut ex,
            json!({"code":"200000","data":[{"symbol":"XBTUSDTM","id":"A","currentQty":-2,
            "positionSide":"SHORT","avgEntryPrice":"40000","currentTimestamp":NOW,"isOpen":true}]}),
        )
        .await;
        let row = only(&rows);
        assert_eq!(row.at("info").at("positionSide").as_str(), Some("SHORT"));
        assert_eq!(row.at("info").at("currentTimestamp").as_i64(), Some(NOW));
    }
    async fn modes(ex: &mut impl ExchangeBase) {
        market(ex, "XBTUSDTM", "USDT");
        for (mode, expected) in [
            (json!(0), Some(false)),
            (json!(1), Some(true)),
            (json!("0"), Some(false)),
            (json!("1"), Some(true)),
            (Json::Null, None),
            (json!(2), None),
            (json!("bad"), None),
            (json!(true), None),
        ] {
            ex.mock_response = json!({"code":"200000","data":{"positionMode":mode}}).into();
            let result = ccxt_pro::runtime::call_typed(
                ex.call_dynamic("fetch_position_mode", &[Value::Null, json!({}).into()]),
            )
            .await;
            assert!(ex
                .last_request_url
                .as_str()
                .unwrap()
                .ends_with("/api/v2/position/getPositionMode"));
            if let Some(flag) = expected {
                let data = result.unwrap();
                assert_eq!(data.at("hedged").as_bool(), Some(flag));
                assert_eq!(Json::from(data.at("info").at("positionMode")), mode);
            } else {
                assert!(result.is_err(), "invalid account mode must fail");
            }
        }
    }
    #[tokio::test]
    async fn strict_mode_rest() {
        modes(&mut ccxt_pro::exchanges::Kucoinfutures::new(cfg())).await;
    }
    #[tokio::test]
    async fn strict_mode_pro() {
        modes(&mut ccxt_pro::Kucoinfutures::new(cfg())).await;
    }
}
