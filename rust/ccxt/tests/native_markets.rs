//! Replay raw public market responses through load_markets, create_order and
//! the venue signer. No request leaves the mocked transport.
use ccxt::{
    exchange::exact::{MarketCatalog, MarketRules, Reject, Side, Unit},
    Config, ExchangeBase, Params, Value,
};
use serde_json::json;
const SYMBOL: &str = "BTC/USDT:USDT";
fn fixture(v: &str) -> (&'static str, serde_json::Value) {
    match v {
        "binance" | "aster" => (
            if v == "aster" {
                "/fapi/v3/exchangeInfo"
            } else {
                "/fapi/v1/exchangeInfo"
            },
            json!({
          "serverTime":1700000000123_i64,"symbols":[{"symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT",
          "marginAsset":"USDT","contractType":"PERPETUAL","status":"TRADING","orderTypes":["LIMIT","MARKET"],"timeInForce":["GTC","GTX"],
          "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.1","minPrice":"0.1","maxPrice":"900000"},
             {"filterType":"LOT_SIZE","minQty":"0.001","maxQty":"1000","stepSize":"0.001"},
             {"filterType":"MARKET_LOT_SIZE","minQty":"0.002","maxQty":"200","stepSize":"0.002"},
             {"filterType":"MIN_NOTIONAL","notional":"50"}]}]}),
        ),
        "bybit" => (
            "category=linear",
            json!({"retCode":0,"time":1700000000123_i64,"result":{"category":"linear","list":[
          {"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT","settleCoin":"USDT","contractType":"LinearPerpetual","status":"Trading",
           "priceFilter":{"tickSize":"0.1","minPrice":"0.1","maxPrice":"900000"},
           "lotSizeFilter":{"qtyStep":"0.001","minOrderQty":"0.001","maxOrderQty":"1000","minNotionalValue":"50"}}]}}),
        ),
        "okx" => (
            "instType=SWAP",
            json!({"code":"0","data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","uly":"BTC-USDT",
           "ctVal":"0.01","ctValCcy":"BTC","ctType":"linear","settleCcy":"USDT","state":"live","lotSz":"1","tickSz":"0.1","minSz":"1","maxLmtSz":"500"}]}),
        ),
        "gate" => (
            "/futures/usdt/contracts",
            json!([{"name":"BTC_USDT","type":"direct","status":"trading","order_price_round":"0.1",
           "order_price_deviate":"0.1","mark_price":"47000","order_size_min":1,"order_size_max":2000,"quanto_multiplier":"0.0001"}]),
        ),
        "kucoinfutures" => (
            "/contracts/active",
            json!({"code":"200000","data":[{"symbol":"XBTUSDTM","baseCurrency":"XBT","quoteCurrency":"USDT",
           "settleCurrency":"USDT","multiplier":0.001,"isInverse":false,"lotSize":1,"tickSize":0.1,"maxOrderQty":10000,"maxPrice":900000,
           "status":"Open","nextFundingRateTime":1700000000000_i64}]}),
        ),
        "mexc" => (
            "/contract/detail",
            json!({"code":0,"success":true,"data":[{"symbol":"BTC_USDT","baseCoin":"BTC","quoteCoin":"USDT",
           "settleCoin":"USDT","state":0,"priceUnit":0.1,"volUnit":1,"contractSize":0.0001,"minVol":1,"maxVol":50000}]}),
        ),
        "bingx" => (
            "/swap/v2/quote/contracts",
            json!({"code":0,"data":[{"symbol":"BTC-USDT","currency":"USDT","status":1,
           "apiStateOpen":"true","apiStateClose":"true","pricePrecision":1,"quantityPrecision":4,"tradeMinQuantity":0.0001,"tradeMinUSDT":5}]}),
        ),
        "bitget" => (
            "productType=USDT-FUTURES",
            json!({"code":"00000","requestTime":1700000000123_i64,
          "data":[{"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT","supportMarginCoins":["USDT"],"symbolType":"perpetual","symbolStatus":"normal",
          "pricePlace":"1","priceEndStep":"1","volumePlace":"4","sizeMultiplier":"0.0001","minTradeNum":"0.0001","maxTradeAmount":"100","minTradeUSDT":"5"}]}),
        ),
        _ => unreachable!(),
    }
}
fn config(v: &str) -> Config {
    let ty = if matches!(v, "binance" | "bybit") {
        "linear"
    } else {
        "swap"
    };
    let cfg = Config::new()
        .enable_rate_limit(false)
        .option_str("defaultType", "swap")
        .option(
            "fetchMarkets",
            Params::new()
                .with_strs("types", &[ty])
                .with_bool("fetchTickersFees", false),
        )
        .option_bool("builderFee", false)
        .option_bool("refSet", true)
        .option_bool("uta", false)
        .option_bool("unifiedAccount", false)
        .option_bool("enableUnifiedMargin", false)
        .option_bool("enableUnifiedAccount", true);
    if v == "aster" {
        cfg.private_key(&format!("0x{}", "11".repeat(32)))
            .wallet_address(&format!("0x{}", "11".repeat(20)))
    } else {
        cfg.api_key("offline").secret("offline").password("offline")
    }
}
fn public(ex: &mut impl ExchangeBase, pattern: &str, row: &str) {
    std::sync::Arc::make_mut(&mut ex.has).insert("fetchCurrencies".to_string(), Value::Bool(false));
    let blank = json!({"data":[],"symbols":[],"result":{"list":[]}});
    ex.mock_response_by_url = json!({"!unused":blank,"PreLaunch":blank,(pattern):row}).into();
}
fn private(ex: &mut impl ExchangeBase) {
    ex.mock_response_by_url = Value::Null;
    ex.mock_response=json!({"orderId":"123456","symbol":"BTCUSDT","price":"47000.1","origQty":"0.02","side":"BUY","type":"LIMIT","status":"NEW"}).into();
    ex.last_request_url = Value::Null;
    ex.last_request_body = Value::Null;
}
async fn run(mut ex: impl ExchangeBase, v: &str) {
    let (pattern, row) = fixture(v);
    public(&mut ex, pattern, &row.to_string());
    let catalog = MarketCatalog::load(&mut ex).await.unwrap();
    let m = ExchangeBase::market(&ex, SYMBOL).unwrap();
    assert!(matches!(
        MarketRules::from_market(&m),
        Err(Reject::PrecisionLoss)
    ));
    let r = catalog.rules(SYMBOL).unwrap();
    let time = r.market_time().unwrap();
    assert!(time.received_at_ms > 0);
    assert_eq!(
        time.exchange_time_ms,
        matches!(v, "binance" | "aster" | "bybit" | "bitget").then_some(1700000000123)
    );
    assert_eq!(r.price_tick().to_string(), "0.1");
    assert_eq!(
        r.amount_limits().min().unwrap().to_string(),
        match v {
            "mexc" | "gate" | "kucoinfutures" | "okx" => "1",
            "bingx" | "bitget" => "0.0001",
            _ => "0.001",
        }
    );
    let max = r.amount_limits().max().map(ToString::to_string);
    assert_eq!(
        max.as_deref(),
        match v {
            "gate" => Some("2000"),
            "mexc" => Some("50000"),
            "kucoinfutures" => Some("10000"),
            "okx" => Some("500"),
            "bingx" => None,
            "bitget" => Some("100"),
            _ => Some("1000"),
        }
    );
    assert_eq!(
        r.cost_limits().min().map(ToString::to_string).as_deref(),
        match v {
            "binance" | "aster" | "bybit" => Some("50"),
            "bitget" | "bingx" => Some("5"),
            _ => None,
        }
    );
    let order = r
        .limit(v, Side::Buy, "0.02", Unit::Base, "47000.1")
        .unwrap();
    assert_eq!(
        order.amount().to_string(),
        match v {
            "mexc" | "gate" => "200",
            "kucoinfutures" => "20",
            "okx" => "2",
            _ => "0.02",
        }
    );
    assert_eq!(order.notional().to_string(), "940.002");
    assert_eq!(
        r.limit(v, Side::Buy, "0.02", Unit::Base, "47000.01")
            .unwrap_err(),
        Reject::OffStep
    );
    private(&mut ex);
    let mut params = json!({"clientOrderId":"offline123"});
    if matches!(v, "mexc" | "kucoinfutures" | "bitget" | "okx") {
        params["marginMode"] = json!("cross");
    }
    if matches!(v, "kucoinfutures" | "mexc") {
        params["leverage"] = json!(2);
    }
    order.submit(&mut ex, params.clone().into()).await.unwrap();
    assert!(ex
        .last_request_url
        .as_str()
        .unwrap()
        .starts_with("https://"));

    // Replay exactly the combinations exposed by the gateway for limit
    // reductions, including venues which translate reduceOnly into a leg.
    params["reduceOnly"] = json!(true);
    private(&mut ex);
    let reduction = || {
        r.limit(v, Side::Buy, "0.02", Unit::Base, "47000.1")
            .unwrap()
    };
    let result = reduction().submit(&mut ex, params.clone().into()).await;
    if v == "mexc" {
        assert!(matches!(
            result,
            Err(ccxt::exchange::exact::SubmitError::NotSent(
                Reject::Unsupported
            ))
        ));
        assert!(matches!(ex.last_request_url, Value::Null));
    } else {
        result.unwrap();
    }
    if matches!(v, "okx" | "bybit" | "bingx" | "aster" | "bitget" | "mexc") {
        private(&mut ex);
        params["hedged"] = json!(true);
        match v {
            "okx" => params["posSide"] = json!("short"),
            "bybit" => params["positionIdx"] = json!(2),
            "bingx" | "aster" => params["positionSide"] = json!("SHORT"),
            _ => {}
        }
        let result = reduction().submit(&mut ex, params.into()).await;
        if v == "aster" {
            assert!(matches!(
                result,
                Err(ccxt::exchange::exact::SubmitError::NotSent(
                    Reject::Unsupported
                ))
            ));
            assert!(matches!(ex.last_request_url, Value::Null));
        } else if v == "mexc" {
            // In 4.5.98 a hedged buy-to-close becomes native side 4
            // (sell-to-close according to parseContractOrderSide).
            assert!(matches!(
                result,
                Err(ccxt::exchange::exact::SubmitError::NotSent(
                    Reject::WireMismatch
                ))
            ));
            assert!(matches!(ex.last_request_url, Value::Null));
        } else {
            result.unwrap();
        }
    }
}
macro_rules! venue {
    ($f:literal,$t:ident,$n:ident) => {
        #[cfg(feature=$f)]
        #[tokio::test]
        async fn $n() {
            run(ccxt::$t::new(config($f)), $f).await;
        }
    };
}
venue!("binance", Binance, binance);
venue!("bybit", Bybit, bybit);
venue!("gate", Gate, gate);
venue!("okx", Okx, okx);
venue!("mexc", Mexc, mexc);
venue!("kucoinfutures", Kucoinfutures, kucoin);
venue!("bitget", Bitget, bitget);
venue!("bingx", Bingx, bingx);
venue!("aster", Aster, aster);

#[cfg(feature = "mexc")]
#[tokio::test]
async fn raw_numeric_multiplier_survives_float_projection() {
    let mut ex = ccxt::Mexc::new(config("mexc"));
    let (path, data) = fixture("mexc");
    let text = data
        .to_string()
        .replace("0.0001", "0.000100000000000000001");
    public(&mut ex, path, &text);
    let catalog = MarketCatalog::load(&mut ex).await.unwrap();
    let r = catalog.rules(SYMBOL).unwrap();
    assert_eq!(r.contract_size().to_string(), "0.000100000000000000001");
    assert_eq!(
        r.limit("mexc", Side::Buy, "0.02", Unit::Base, "47000.1")
            .unwrap_err(),
        Reject::OffStep
    );
    let order = r
        .limit(
            "mexc",
            Side::Buy,
            "0.000300000000000000003",
            Unit::Base,
            "47000.1",
        )
        .unwrap();
    assert_eq!(order.amount().to_string(), "3");
    private(&mut ex);
    order
        .submit(&mut ex, json!({"marginMode":"cross","leverage":2}).into())
        .await
        .unwrap();
}

#[cfg(feature = "binance")]
mod pm {
    use super::*;
    use ccxt::exchange::exact::{ShortMode, SubmitError};
    use ShortMode::{Hedge, OneWay};
    fn client() -> ccxt::Binance {
        ccxt::Binance::new(config("binance"))
    }

    async fn load(ex: &mut ccxt::Binance) -> MarketCatalog {
        let (path, data) = fixture("binance");
        public(ex, path, &data.to_string());
        MarketCatalog::load(ex).await.unwrap()
    }

    #[tokio::test]
    async fn reloading_a_float_identical_tick_revokes_the_old_intent() {
        let mut ex = client();
        let mut worker = client();
        let catalog = load(&mut ex).await;
        let r = catalog.rules(SYMBOL).unwrap();
        let order = || {
            r.limit("binance", Side::Buy, "0.02", Unit::Base, "47000.1")
                .unwrap()
        };
        worker.set_markets_from_exchange(&ex);
        private(&mut worker);
        order().submit(&mut worker, json!({}).into()).await.unwrap();
        let (path, mut data) = fixture("binance");
        data["symbols"][0]["filters"][0]["tickSize"] = json!("0.100000000000000000001");
        public(&mut ex, path, &data.to_string());
        let refreshed = MarketCatalog::load(&mut ex).await.unwrap();
        let new = refreshed.rules(SYMBOL).unwrap();
        assert_eq!(new.price_tick().to_string(), "0.100000000000000000001");
        assert_eq!(
            new.limit("binance", Side::Buy, "0.02", Unit::Base, "47000.1")
                .unwrap_err(),
            Reject::OffStep
        );
        worker.set_markets_from_exchange(&ex);
        private(&mut worker);
        assert!(matches!(
            order().submit(&mut worker, json!({}).into()).await,
            Err(SubmitError::NotSent(Reject::MarketChanged))
        ));
        assert!(matches!(worker.last_request_url, Value::Null));
    }

    #[tokio::test]
    async fn no_fabricated_source_or_ambiguous_lot() {
        let mut ex = client();
        let (path, mut data) = fixture("binance");
        public(&mut ex, path, &data.to_string());
        ex.mock_response_by_url = json!({(path):data}).into();
        let predecoded = MarketCatalog::load(&mut ex).await.unwrap();
        assert_eq!(predecoded.rules(SYMBOL).unwrap_err(), Reject::PrecisionLoss);
        let lot = data["symbols"][0]["filters"][1].clone();
        data["symbols"][0]["filters"]
            .as_array_mut()
            .unwrap()
            .push(lot);
        public(&mut ex, path, &data.to_string());
        assert!(MarketCatalog::load(&mut ex)
            .await
            .unwrap()
            .rules(SYMBOL)
            .is_err());
    }

    #[tokio::test]
    async fn unavailable_limit_and_gtx_are_not_sent() {
        for field in ["orderTypes", "timeInForce"] {
            let mut ex = client();
            let (path, mut data) = fixture("binance");
            data["symbols"][0][field] = if field == "timeInForce" {
                json!(["GTC"])
            } else {
                json!(["MARKET"])
            };
            public(&mut ex, path, &data.to_string());
            let catalog = MarketCatalog::load(&mut ex).await.unwrap();
            let r = catalog.rules(SYMBOL).unwrap();
            private(&mut ex);
            let order = r.reduce_short_limit("0.02", OneWay, "47000.1").unwrap();
            assert!(matches!(
                order.submit(&mut ex, "offline125").await,
                Err(SubmitError::NotSent(Reject::Unsupported))
            ));
            assert!(matches!(ex.last_request_url, Value::Null));
        }
    }

    #[tokio::test]
    async fn market_lot_and_authorization_are_not_inferred() {
        for field in ["orderTypes", "stepSize", "maxQty", "minQty"] {
            let mut ex = client();
            let (path, mut data) = fixture("binance");
            let symbol = &mut data["symbols"][0];
            if field == "orderTypes" {
                symbol[field] = json!(["LIMIT"]);
            } else {
                symbol["filters"][2].as_object_mut().unwrap().remove(field);
            }
            public(&mut ex, path, &data.to_string());
            let catalog = MarketCatalog::load(&mut ex).await.unwrap();
            let r = catalog.rules(SYMBOL).unwrap();
            assert!(r.reduce_short_market("0.02", OneWay, None).is_err());
            assert!(r
                .limit("binance", Side::Buy, "0.02", Unit::Base, "47000.1")
                .is_ok());
        }
    }

    #[tokio::test]
    async fn exact_market_amount_is_not_rounded_and_no_price_is_injected() {
        let mut ex = client();
        let (path, mut data) = fixture("binance");
        data["symbols"][0]["filters"][2]["stepSize"] = json!("0.00000000000000000001");
        public(&mut ex, path, &data.to_string());
        let catalog = MarketCatalog::load(&mut ex).await.unwrap();
        let r = catalog.rules(SYMBOL).unwrap();
        assert_eq!(
            r.market_amount_step().unwrap().to_string(),
            "0.00000000000000000001"
        );
        let order = r
            .reduce_short_market("0.02000000000000000001", OneWay, None)
            .unwrap();
        private(&mut ex);
        order.submit(&mut ex, "offline125").await.unwrap();
        let body = ex.last_request_body.as_str().unwrap();
        assert!(body
            .split('&')
            .any(|v| v == "quantity=0.02000000000000000001"));
        assert!(!body.split('&').any(|v| v.starts_with("price=")));
    }

    #[tokio::test]
    async fn only_short_reduction_is_available_on_market() {
        let mut ex = client();
        let catalog = load(&mut ex).await;
        let r = catalog.rules(SYMBOL).unwrap();
        assert_eq!(
            r.reduce_short_market("0.003", OneWay, None).unwrap_err(),
            Reject::OffStep
        );
        assert_eq!(
            r.reduce_short_market("202", OneWay, None).unwrap_err(),
            Reject::OutsideLimits
        );
        assert_eq!(
            r.reduce_short_market("0.02", Hedge, None).unwrap_err(),
            Reject::ReferenceRequired
        );
        assert_eq!(
            r.reduce_short_market("0.02", Hedge, Some("2499.999999999999999999"))
                .unwrap_err(),
            Reject::OutsideLimits
        );
        assert!(r.reduce_short_limit("0.002", Hedge, "10").is_err());
        for mode in [OneWay, Hedge] {
            for market in [true, false] {
                private(&mut ex);
                let order = if market {
                    r.reduce_short_market("0.02", mode, Some("2500"))
                } else {
                    r.reduce_short_limit("0.02", mode, "47000.1")
                }
                .unwrap();
                order.submit(&mut ex, "offline123").await.unwrap();
                assert!(ex
                    .last_request_url
                    .as_str()
                    .unwrap()
                    .ends_with("/papi/v1/um/order"));
                let pairs = ex
                    .last_request_body
                    .as_str()
                    .unwrap()
                    .split('&')
                    .filter_map(|p| p.split_once('='));
                let field = |key: &str| pairs.clone().find(|(k, _)| *k == key).map(|(_, v)| v);
                assert_eq!(field("type"), Some(if market { "MARKET" } else { "LIMIT" }));
                assert_eq!(field("side"), Some("BUY"));
                assert_eq!(field("price"), (!market).then_some("47000.1"));
                assert_eq!(field("timeInForce"), (!market).then_some("GTX"));
                assert_eq!(field("reduceOnly"), (mode == OneWay).then_some("true"));
                assert_eq!(field("positionSide"), (mode == Hedge).then_some("SHORT"));
                assert_eq!(field("quantity"), Some("0.02"));
                assert_eq!(field("newClientOrderId"), Some("offline123"));
                assert!(field("signature").is_some());
            }
        }
        private(&mut ex);
        r.reduce_short_limit("0.002", OneWay, "10")
            .unwrap()
            .submit(&mut ex, "offline124")
            .await
            .unwrap();
    }
}
