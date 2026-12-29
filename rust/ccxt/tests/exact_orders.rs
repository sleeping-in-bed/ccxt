//! Offline integration coverage. The exchange's actual create_order and sign
//! implementations run. Only the HTTP response is substituted.
#[cfg(any(feature = "binance", feature = "mexc", feature = "gate"))]
use ccxt::{exchange::exact::SubmitError, Value};
use ccxt::{
    exchange::exact::{MarketRules, Reject, Side, Unit},
    Config, ExchangeBase,
};
use serde_json::{json, Value as Json};

fn market(id: &str, contract: &str, step: &str, tick: &str) -> Json {
    json!({
        "id":id, "symbol":"BTC/USDT:USDT", "type":"swap", "swap":true,
        "active":true, "spot":false, "future":false, "linear":true, "inverse":false,
        "base":"BTC","quote":"USDT","settle":"USDT","baseId":"BTC","quoteId":"USDT","settleId":"USDT",
        "contract":true,"contractSize":contract,"precision":{"price":tick,"amount":step},
        "limits":{"price":{},"amount":{},"cost":{}},
        "info":{"symbol":id,"orderTypes":["LIMIT"],"timeInForce":["GTC"],"contractType":"PERPETUAL",
            "instId":id,"ctVal":contract,"ctValCcy":"BTC","quanto_multiplier":contract,"multiplier":contract}
    })
}

fn rules(m: &Json) -> MarketRules {
    MarketRules::from_json(&serde_json::to_vec(m).unwrap()).unwrap()
}

#[test]
fn exact_rules_before_float_decoding() {
    let r = MarketRules::from_json(
        br#"{
        "id":"BTC_USDT","symbol":"BTC/USDT:USDT","swap":true,"linear":true,"inverse":false,
        "precision":{"amount":1,"price":1.00000000000000000001e-8},
        "contractSize":0.000100000000000000001,
        "limits":{"amount":{"max":"20"},"price":{},"cost":{}}
    }"#,
    )
    .unwrap();
    assert_eq!(r.price_tick().to_string(), "0.0000000100000000000000000001");
    assert_eq!(r.contract_size().to_string(), "0.000100000000000000001");
    let tick = r.price_tick().to_string();
    let order = r
        .limit(
            "gate",
            Side::Buy,
            "0.000300000000000000003",
            Unit::Base,
            &tick,
        )
        .unwrap();
    assert_eq!(order.amount().to_string(), "3");
    assert_eq!(order.unit(), Unit::Contracts);
    assert_eq!(
        r.limit("gate", Side::Buy, "0.0003", Unit::Base, &tick)
            .unwrap_err(),
        Reject::OffStep
    );
    assert_eq!(
        r.limit("gate", Side::Buy, "3", Unit::Contracts, "0.00000001")
            .unwrap_err(),
        Reject::OffStep
    );
    assert_eq!(
        r.limit("gate", Side::Buy, "21", Unit::Contracts, &tick)
            .unwrap_err(),
        Reject::OutsideLimits
    );
}

#[test]
fn rejects_rounding_and_checks_minimum_before_submission() {
    let mut m = market("BTCUSDT", "1", "0.00000000000000000001", "0.05");
    m["limits"]["cost"] = json!({"min":"50.0000000000000000001","max":"100"});
    let r = rules(&m);
    let intent = |q, p| r.limit("binance", Side::Buy, q, Unit::Base, p);
    assert_eq!(
        intent("5.00000000000000000001", "10.00")
            .unwrap()
            .notional()
            .to_string(),
        "50.0000000000000000001"
    );
    assert_eq!(intent("5", "10").unwrap_err(), Reject::OutsideLimits);
    assert_eq!(intent("5.01", "10.025").unwrap_err(), Reject::OffStep);
    assert_eq!(
        intent("5.01", "10.04999999999999999999").unwrap_err(),
        Reject::OffStep
    );
    assert_eq!(
        intent("10.00000000000000000001", "10").unwrap_err(),
        Reject::OutsideLimits
    );
    assert_eq!(intent("10.0", "10.000").unwrap().amount().to_string(), "10");
    for q in ["", "0", "-1", "1..2", "1_000", "NaN", " 5", "1e9999999"] {
        assert!(intent(q, "10").is_err());
    }
    assert_eq!(
        r.limit("hyperliquid", Side::Buy, "6", Unit::Base, "10")
            .unwrap_err(),
        Reject::Unsupported
    );
}

#[allow(dead_code)]
fn config() -> Config {
    Config::new()
        .enable_rate_limit(false)
        .option_str("defaultType", "swap")
        .option_int("maxRetriesOnFailure", 0)
        .option_int("maxRetries", 0)
        .option_bool("builderFee", false)
        .option_bool("refSet", true)
        .option_bool("uta", false)
        .api_key("offline")
        .secret("offline")
        .password("offline")
}

#[allow(dead_code)]
fn setup(e: &mut impl ExchangeBase, m: Json) {
    e.set_markets(json!([m]).into(), &[]);
    e.mock_response=json!({"orderId":"123456","symbol":"BTCUSDT","price":"47000","origQty":"0.02","side":"BUY","type":"LIMIT","status":"NEW"}).into();
}

#[cfg(feature = "binance")]
#[tokio::test]
async fn original_digits_reach_the_signed_form() {
    for (quantity, price, step, tick) in [
        (
            "9007199254740993",
            "0.00000000000000000001234567890123456789",
            "1",
            "1e-38",
        ),
        (
            "0.02000000000000000001",
            "47000.1000000000001",
            "1e-20",
            "1e-13",
        ),
        ("1.0000000000000001", "1.0000000000000001", "1e-16", "1e-16"),
    ] {
        let mut ex = ccxt::Binance::new(config());
        let m = market("BTCUSDT", "1", step, tick);
        let intent = rules(&m)
            .limit("binance", Side::Buy, quantity, Unit::Base, price)
            .unwrap();
        setup(&mut ex, m);
        intent
            .submit(&mut ex, json!({"clientOrderId":"offline123"}).into())
            .await
            .unwrap();
        let body = ex.last_request_body.as_str().unwrap();
        let field = |key: &str| {
            body.split('&')
                .filter_map(|pair| pair.split_once('='))
                .find(|(k, _)| *k == key)
                .unwrap()
                .1
        };
        assert_eq!(field("quantity"), quantity);
        assert_eq!(field("price"), price);
        assert!(!field("signature").is_empty());
        println!(
            "signed quantity={} price={}",
            field("quantity"),
            field("price")
        );
    }
}

#[cfg(feature = "binance")]
#[tokio::test]
async fn changed_market_and_parameter_overrides_are_not_sent() {
    let mut ex = ccxt::Binance::new(config());
    let m = market("BTCUSDT", "1", "0.01", "0.1");
    let intent = || {
        rules(&m)
            .limit("binance", Side::Buy, "1", Unit::Base, "10")
            .unwrap()
    };
    setup(&mut ex, m.clone());
    assert!(matches!(
        intent().submit(&mut ex, json!({"price":"11"}).into()).await,
        Err(SubmitError::NotSent(Reject::InvalidParams))
    ));
    setup(&mut ex, market("BTCUSDT", "1", "0.01", "0.5"));
    assert!(matches!(
        intent().submit(&mut ex, json!({}).into()).await,
        Err(SubmitError::NotSent(Reject::MarketChanged))
    ));
    assert!(matches!(ex.last_request_url, Value::Null));
}

#[allow(dead_code)]
async fn submit_fixture(
    mut ex: impl ExchangeBase,
    venue: &str,
    id: &str,
    size: &str,
    step: &str,
    native: &str,
) {
    let mut m = market(id, size, step, "0.1");
    if venue == "gate" {
        m["settleId"] = json!("usdt");
    }
    let order = rules(&m)
        .limit(venue, Side::Buy, "0.02", Unit::Base, "47000.1")
        .unwrap();
    assert_eq!(order.amount().to_string(), native);
    assert_eq!(order.notional().to_string(), "940.002");
    setup(&mut ex, m);
    let mut params = json!({"clientOrderId":"offline123"});
    if matches!(venue, "mexc" | "kucoinfutures" | "bitget" | "okx") {
        params["marginMode"] = json!("cross");
    }
    if matches!(venue, "kucoinfutures" | "mexc") {
        params["leverage"] = json!(2);
    }
    order.submit(&mut ex, params.into()).await.unwrap();
    assert!(ex
        .last_request_url
        .as_str()
        .unwrap()
        .starts_with("https://"));
}

macro_rules! venue {
    ($name:ident, $feature:literal,$ty:ident,$id:literal,$contract:literal,$step:literal,$native:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        async fn $name() {
            submit_fixture(
                ccxt::$ty::new(config()),
                $feature,
                $id,
                $contract,
                $step,
                $native,
            )
            .await;
        }
    };
}
venue!(binance, "binance", Binance, "BTCUSDT", "1", "0.001", "0.02");
venue!(bybit, "bybit", Bybit, "BTCUSDT", "1", "0.001", "0.02");
venue!(bitget, "bitget", Bitget, "BTCUSDT", "1", "0.0001", "0.02");
venue!(bingx, "bingx", Bingx, "BTC-USDT", "1", "0.0001", "0.02");
venue!(okx, "okx", Okx, "BTC-USDT-SWAP", "0.01", "0.01", "2");
venue!(gate, "gate", Gate, "BTC_USDT", "0.0001", "1", "200");
venue!(
    kucoin,
    "kucoinfutures",
    Kucoinfutures,
    "XBTUSDTM",
    "0.001",
    "1",
    "20"
);
venue!(mexc, "mexc", Mexc, "BTC_USDT", "0.0001", "1", "200");

#[cfg(feature = "aster")]
#[tokio::test]
async fn aster() {
    // Synthetic fixture only. The mock intercepts transport after signing.
    let cfg = Config::new()
        .enable_rate_limit(false)
        .option_bool("builderFee", false)
        .private_key(&format!("0x{}", "11".repeat(32)))
        .wallet_address(&format!("0x{}", "11".repeat(20)));
    submit_fixture(
        ccxt::Aster::new(cfg),
        "aster",
        "BTCUSDT",
        "1",
        "0.001",
        "0.02",
    )
    .await;
}

#[cfg(feature = "mexc")]
#[tokio::test]
async fn lossy_numeric_adapter_is_not_sent() {
    let mut ex = ccxt::Mexc::new(config());
    let m = market("BTC_USDT", "0.0001", "1", "1e-13");
    let order = rules(&m)
        .limit(
            "mexc",
            Side::Buy,
            "200",
            Unit::Contracts,
            "47000.1000000000001",
        )
        .unwrap();
    setup(&mut ex, m);
    let result = order
        .submit(&mut ex, json!({"marginMode":"cross","leverage":2}).into())
        .await;
    assert!(
        matches!(result, Err(SubmitError::NotSent(Reject::WireMismatch))),
        "{result:?}"
    );
    assert!(matches!(ex.last_request_url, Value::Null));
}

#[test]
fn rejects_a_market_already_decoded_to_float() {
    let mut m = market("BTCUSDT", "1", "0.01", "0.1");
    m["precision"]["price"] = json!(0.1);
    let typed = ccxt::types::Market::from_value(m.into());
    assert_eq!(
        MarketRules::from_market(&typed).unwrap_err(),
        Reject::PrecisionLoss
    );
}

#[test]
fn cross_language_quantity_examples() {
    let cases: Vec<Json> =
        serde_json::from_str(include_str!("fixtures/exact_order_cases.json")).unwrap();
    for c in cases {
        let field = |k: &str| c[k].as_str().unwrap();
        let mut m = market(
            "BTCUSDT",
            field("contractSize"),
            field("step"),
            field("tick"),
        );
        m["limits"]["cost"]["min"] = c["minCost"].clone();
        let unit = match field("unit") {
            "base" => Unit::Base,
            "contracts" => Unit::Contracts,
            _ => panic!("bad test unit"),
        };
        match rules(&m).limit(
            field("venue"),
            Side::Buy,
            field("quantity"),
            unit,
            field("price"),
        ) {
            Ok(o) => {
                assert_eq!(o.amount().to_string(), field("native"));
                assert_eq!(
                    if o.unit() == Unit::Base {
                        "base"
                    } else {
                        "contracts"
                    },
                    field("nativeUnit")
                );
            }
            Err(reason) => assert_eq!(format!("{reason:?}"), field("reject")),
        }
    }
}

#[cfg(feature = "binance")]
#[tokio::test]
async fn portfolio_margin_uses_the_same_exact_boundary() {
    let mut ex = ccxt::Binance::new(config());
    let m = market("BTCUSDT", "1", "0.001", "0.0000000000000001");
    let order = rules(&m)
        .limit(
            "binance",
            Side::Sell,
            "0.002",
            Unit::Base,
            "47000.0000000000000001",
        )
        .unwrap();
    setup(&mut ex, m);
    order
        .submit(
            &mut ex,
            json!({"portfolioMargin":true,"clientOrderId":"offlinePM"}).into(),
        )
        .await
        .unwrap();
    assert!(ex
        .last_request_url
        .as_str()
        .unwrap()
        .ends_with("/papi/v1/um/order"));
    assert!(ex
        .last_request_body
        .as_str()
        .unwrap()
        .split('&')
        .any(|v| v == "price=47000.0000000000000001"));
}

#[cfg(feature = "gate")]
#[tokio::test]
async fn gate_sell_uses_negative_whole_contracts() {
    let mut ex = ccxt::Gate::new(config());
    let mut m = market("BTC_USDT", "0.0001", "1", "0.1");
    m["settleId"] = json!("usdt");
    let order = rules(&m)
        .limit("gate", Side::Sell, "0.02", Unit::Base, "47000.1")
        .unwrap();
    setup(&mut ex, m);
    order
        .submit(&mut ex, json!({"clientOrderId":"offlineSell"}).into())
        .await
        .unwrap();
    let body: Json = serde_json::from_str(ex.last_request_body.as_str().unwrap()).unwrap();
    assert_eq!(body["size"].as_f64(), Some(-200.));
}

#[cfg(feature = "gate")]
#[tokio::test]
async fn reject_changed_contract_size_with_same_float_projection() {
    let mut ex = ccxt::Gate::new(config());
    let mut m = market("BTC_USDT", "0.000100000000000000001", "1", "0.1");
    m["settleId"] = json!("usdt");
    let order = rules(&m)
        .limit("gate", Side::Buy, "2", Unit::Contracts, "10")
        .unwrap();
    m["contractSize"] = json!("0.0001");
    setup(&mut ex, m);
    let result = order.submit(&mut ex, json!({}).into()).await;
    assert!(matches!(
        result,
        Err(SubmitError::NotSent(Reject::MarketChanged))
    ));
    assert!(matches!(ex.last_request_url, Value::Null));
}
