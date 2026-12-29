//! Offline REST + WebSocket fixtures for Rust Pro position streams.
#![cfg(any(
    feature = "bybit",
    feature = "aster",
    feature = "gate",
    feature = "kucoinfutures",
    feature = "bingx"
))]

use ccxt_pro::{
    pro::ws_client,
    serde_json::{json, Value as Json},
    ExchangeBase, Value,
};
use tokio::time::{timeout, Duration};

const SYMBOL: &str = "BTC/USDT:USDT";
const WAIT: Duration = Duration::from_secs(2);

#[allow(dead_code)] // The fixture is also compiled one venue at a time.
#[derive(Clone, Copy, PartialEq)]
enum Venue {
    Bybit,
    Aster,
    Gate,
    Kucoin,
    Bingx,
}
use Venue::*;

impl Venue {
    fn id(self) -> &'static str {
        match self {
            Gate => "BTC_USDT",
            Kucoin => "XBTUSDTM",
            Bingx => "BTC-USDT",
            _ => "BTCUSDT",
        }
    }
    fn row(self, n: i64) -> Json {
        let size = n.to_string();
        match self {
            Bybit => {
                json!({"symbol":self.id(),"side":"Buy","size":size,"positionIdx":0,"avgPrice":"40000","markPrice":"40000","leverage":"10","tradeMode":0,"positionValue":"40000","updatedTime":"1700000010000"})
            }
            Aster => {
                json!({"symbol":self.id(),"positionSide":"BOTH","positionAmt":size,"entryPrice":"40000","markPrice":"41000","notional":"41000","leverage":"10","marginType":"cross","updateTime":1700000000000_i64})
            }
            Gate => {
                json!({"contract":self.id(),"size":n,"mode":"single","leverage":"10","entry_price":"40000","mark_price":"41000","value":"41000","margin":"4000","time_ms":1700000010000_i64})
            }
            Kucoin => {
                json!({"symbol":self.id(),"id":"offline-id","currentQty":n,"avgEntryPrice":"40000","markPrice":"41000","leverage":"10","isOpen":true})
            }
            Bingx => {
                json!({"symbol":self.id(),"positionId":"offline-id","positionAmt":size,"positionSide":"LONG","avgPrice":"40000","markPrice":"41000","leverage":10})
            }
        }
    }
    fn rest(self, n: i64) -> Value {
        let row = self.row(n);
        let body = match self {
            Bybit => {
                json!({"category=inverse":{"retCode":0,"result":{"list":[]}},"category=linear":{"retCode":0,"result":{"list":[row]}}})
            }
            Gate => json!({"positions":[row]}),
            Aster => json!({"leverageBracket":[],"positionRisk":[row]}),
            Bingx => json!({"positions":{"code":0,"data":[row]}}),
            Kucoin => json!({"positions":{"code":"200000","data":[row]}}),
        };
        body.into()
    }
    fn delta(self, n: i64) -> Value {
        let msg = match self {
            Bybit => json!({"topic":"position","data":[self.row(n)]}),
            Gate => json!({"channel":"futures.positions","event":"update","result":[self.row(n)]}),
            Kucoin => {
                json!({"T":"positionAll.FUTURES","d":{"s":self.id(),"pi":"offline-id","q":n.to_string(),"eP":"40000","mP":"41000"}})
            }
            Bingx | Aster => {
                json!({"e":"ACCOUNT_UPDATE","E":1700000010000_i64,"a":{"B":[],"m":"ORDER","P":[{"s":self.id(),"pa":n.to_string(),"ps":"LONG","ep":"40000","up":"0","mt":"cross"}]}})
            }
        };
        msg.into()
    }
}

fn fixture<E: ExchangeBase>(
    v: Venue,
    new: fn(Value) -> E,
    tag: &str,
    manual: bool,
    n: i64,
) -> (E, String) {
    let base = format!("wss://offline.invalid/fx/{tag}");
    let url = match v {
        Aster => format!("{base}/test"),
        Kucoin => format!("{base}?token=test"),
        Bingx => format!("{base}?listenKey=test"),
        _ => base.clone(),
    };
    let urls = match v {
        Bybit => json!({"ws":{"private":{"contract":base}}}),
        Gate => json!({"swap":{"usdt":base}}),
        Aster => json!({"ws":{"private":{"swap":base}}}),
        Kucoin => json!({"ws":{"private":base}}),
        Bingx => json!({"ws":{"linear":base}}),
    };
    let mut cfg = json!({"apiKey":format!("offline-{n}"),"secret":"offline","password":"offline","uid":"123",
        "enableRateLimit":false,"urls":{"api":urls},"options":{"defaultType":"swap","defaultSubType":"linear",
        "enableUnifiedAccount":true,"enableUnifiedMargin":false,"uta":false,"utaToken":"test","utaTokenLastUpdate":4102444800000_i64,
        "builderFee":false,"listenKey":"test","lastAuthenticatedTime":4102444800000_i64}});
    if v == Aster {
        cfg["privateKey"] = json!(format!("0x{}", "11".repeat(32)));
        cfg["options"]["listenKey"] = json!({"swap":"test"});
        cfg["options"]["lastAuthenticatedTime"] = json!({"swap":4102444800000_i64});
    }
    if v == Bingx && tag == "bingx-await" {
        cfg["options"]["watchPositions"] =
            json!({"fetchPositionsSnapshot":true,"awaitPositionsSnapshot":true});
    }
    if manual {
        cfg["options"]["watchPositions"] =
            json!({"fetchPositionsSnapshot":false,"awaitPositionsSnapshot":false});
    }
    let mut ex = new(cfg.into());
    ex.set_markets(json!([{"id":v.id(),"symbol":SYMBOL,"base":"BTC","quote":"USDT","settle":"USDT","type":"swap","linear":true,"swap":true,"contract":true,"contractSize":1,"inverse":false,"spot":false,"precision":{"amount":0.001,"price":0.1}}]).into(),&[]);
    ex.mock_response_by_url = v.rest(n);
    ex.internals
        .position_sockets
        .scope()
        .with(|| connect(v, &url));
    (ex, url)
}
fn connect(v: Venue, url: &str) {
    ws_client::mock_setup(url);
    if v == Bybit {
        ws_client::mock_inject(url, json!({"op":"auth","success":true,"ret_msg":""}).into());
    }
}
fn params() -> Value {
    json!({"type":"swap","subType":"linear"}).into()
}
async fn watch(ex: &mut impl ExchangeBase) -> Value {
    ex.call_dynamic(
        "watch_positions",
        &[Value::Null, Value::Null, Value::Null, params()],
    )
    .await
}
fn check(data: Value, n: i64) {
    let rows = data.as_array().expect("expected positions array");
    assert_eq!(rows.len(), 1, "unexpected watch result {data:?}");
    assert_eq!(rows[0].at("symbol").as_str(), Some(SYMBOL), "{data:?}");
    assert_eq!(rows[0].at("contracts").as_f64(), Some(n as f64), "{data:?}");
}
async fn receive(ex: &mut impl ExchangeBase, n: i64) {
    check(
        timeout(WAIT, watch(ex)).await.expect("positions timeout"),
        n,
    );
}
async fn quiet(ex: &mut impl ExchangeBase) {
    assert!(
        timeout(Duration::from_millis(100), watch(ex))
            .await
            .is_err(),
        "duplicate return on idle stream"
    );
}
async fn exercise<E: ExchangeBase>(v: Venue, new: fn(Value) -> E, tag: &str, manual: bool) {
    let (mut ex, url) = fixture(v, new, tag, manual, 1);
    if manual {
        check(
            ex.call_dynamic("fetch_positions", &[Value::Null, params()])
                .await,
            1,
        );
    } else {
        receive(&mut ex, 1).await;
    }
    quiet(&mut ex).await;
    let scope = ex.internals.position_sockets.scope();
    scope.with(|| ws_client::mock_inject(&url, v.delta(2)));
    receive(&mut ex, 2).await;
    // Close the socket while the consumer is blocked in the real drive loop.
    let waiter = ccxt_pro::runtime::call_typed(watch(&mut ex));
    let (result, ()) = tokio::join!(biased;
        timeout(WAIT, waiter),
        async { scope.with(||ws_client::drop_client(&url)); },
    );
    assert!(result
        .expect("disconnect must wake the consumer")
        .unwrap_err()
        .to_string()
        .contains("NetworkError"));
    ex.mock_response_by_url = v.rest(3);
    scope.with(|| connect(v, &url));
    if manual {
        check(
            ex.call_dynamic("fetch_positions", &[Value::Null, params()])
                .await,
            3,
        );
    } else {
        receive(&mut ex, 3).await;
    }
    quiet(&mut ex).await;
    scope.with(|| ws_client::mock_inject(&url, v.delta(0)));
    receive(&mut ex, 0).await;
    scope.with(|| ws_client::drop_client(&url));
}
// Deliberately use the identical URL and symbol for both instances. Interleave
// the waiters on a single Tokio worker, then replace only one socket.
async fn isolated<E: ExchangeBase>(v: Venue, new: fn(Value) -> E, tag: &str) {
    let (mut a, url) = fixture(v, new, tag, false, 1);
    let (mut b, other) = fixture(v, new, tag, false, 9);
    assert_eq!(url, other);
    let (sa, sb) = (
        a.internals.position_sockets.scope(),
        b.internals.position_sockets.scope(),
    );
    tokio::join!(receive(&mut a, 1), receive(&mut b, 9));
    tokio::join!(quiet(&mut a), quiet(&mut b));
    sa.with(|| ws_client::mock_inject(&url, v.delta(2)));
    sb.with(|| ws_client::mock_inject(&url, v.delta(8)));
    tokio::join!(receive(&mut b, 8), receive(&mut a, 2));
    sa.with(|| {
        ws_client::drop_client(&url);
        connect(v, &url)
    });
    a.mock_response_by_url = v.rest(4);
    sb.with(|| ws_client::mock_inject(&url, v.delta(7)));
    tokio::join!(receive(&mut a, 4), receive(&mut b, 7));
}

#[cfg(feature = "bingx")]
#[tokio::test]
async fn bingx_explicit_await() {
    exercise(Bingx, |cfg| ccxt_pro::Bingx::new(cfg), "bingx-await", false).await;
}

macro_rules! venue {
    ($feature:literal,$name:ident,$kind:ident,$ty:ident) => {
        #[cfg(feature=$feature)]
        mod $name {
            use super::*;
            fn new(v: Value) -> ccxt_pro::$ty {
                ccxt_pro::$ty::new(v)
            }
            #[tokio::test]
            async fn automatic() {
                exercise($kind, new, concat!($feature, "-auto"), false).await;
            }
            #[tokio::test]
            async fn same_url_accounts() {
                isolated($kind, new, concat!($feature, "-accounts")).await;
            }
            #[tokio::test]
            async fn manual() {
                exercise($kind, new, concat!($feature, "-manual"), true).await;
            }
        }
    };
}
venue!("bybit", bybit, Bybit, Bybit);
venue!("aster", aster, Aster, Aster);
venue!("gate", gate, Gate, Gate);
venue!("kucoinfutures", kucoin, Kucoin, Kucoinfutures);
venue!("bingx", bingx, Bingx, Bingx);
