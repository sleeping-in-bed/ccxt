//! Inject bad signer output at the last CCXT boundary. No network is used.
use ccxt::{
    exchange::{
        exact::{MarketRules, Reject, Side, SubmitError, Unit},
        DerivedExchange,
    },
    value::Dict,
    Exchange, ExchangeBase, ExchangeRuntime, Value,
};
use serde_json::json;
use std::{future::Future, pin::Pin};

struct Signer {
    ex: Exchange,
    params: Value,
    body: String,
    url: String,
    calls: usize,
    replay: bool,
}

impl std::ops::Deref for Signer {
    type Target = Exchange;
    fn deref(&self) -> &Exchange {
        &self.ex
    }
}
impl std::ops::DerefMut for Signer {
    fn deref_mut(&mut self) -> &mut Exchange {
        &mut self.ex
    }
}
impl DerivedExchange for Signer {
    fn sign(&mut self, _path: &str, _args: &[Value]) -> Option<Dict> {
        self.calls += 1;
        let result: Value = json!({"url":self.url,"body":self.body,"method":"POST"}).into();
        result.as_map().cloned().map(Into::into)
    }
}
impl ExchangeBase for Signer {
    fn call_dynamic<'a>(
        &'a mut self,
        method: &'a str,
        _args: &'a [Value],
    ) -> Pin<Box<dyn Future<Output = Value> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!(method, "create_order");
            let result = self
                .request_typed("order", &[], "POST", self.params.clone(), Value::Null)
                .await;
            if self.replay {
                assert!(result.is_ok());
                assert!(self
                    .request_typed("order", &[], "POST", self.params.clone(), Value::Null)
                    .await
                    .is_err());
                panic!("[NetworkError] lost order response");
            }
            result.unwrap_or_else(|e| panic!("{e}"))
        })
    }
}

fn fixture(venue: &str, body: &str) -> (Signer, MarketRules) {
    let mut s = Signer {
        ex: Exchange::new(None),
        params:
            json!({"symbol":"BTCUSDT","price":"47000.1","quantity":"2","side":"BUY","type":"LIMIT"})
                .into(),
        body: body.to_owned(),
        url: "https://offline.invalid/fapi/v1/order".into(),
        calls: 0,
        replay: false,
    };
    s.id = Value::from(venue);
    s.precisionMode = Value::Int(ccxt::runtime::TICK_SIZE);
    let m = json!({"id":"BTCUSDT","symbol":"BTC/USDT:USDT","type":"swap","contract":true,"linear":true,"swap":true,
        "inverse":false,"spot":false,"base":"BTC","quote":"USDT","settle":"USDT","contractSize":"1",
        "precision":{"price":"0.1","amount":"1"},"limits":{"amount":{},"cost":{},"price":{}}});
    s.set_markets(json!([m]).into(), &[]);
    s.enableRateLimit = Value::Bool(false);
    s.mock_response = json!({"orderId":123}).into();
    let rules =
        MarketRules::from_market(&ExchangeBase::market(&s, "BTC/USDT:USDT").unwrap()).unwrap();
    (s, rules)
}
const GOOD: &str = "side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1&quantity=2";

#[tokio::test]
async fn unsigned_change_never_reaches_signer() {
    let (mut ex, r) = fixture("binance", GOOD);
    ex.params = json!({"symbol":"BTCUSDT","quantity":3,"price":"47000.1"}).into();
    let order = r
        .limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
        .unwrap();
    assert!(matches!(
        order.submit(&mut ex, json!({}).into()).await,
        Err(SubmitError::NotSent(Reject::WireMismatch))
    ));
    assert_eq!(ex.calls, 0);
    assert!(matches!(ex.last_request_url, Value::Null));
}

#[tokio::test]
async fn drift_missing_or_duplicate_fields_do_not_reach_transport() {
    for body in [
        "side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1000000000001&quantity=2",
        "side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1&quantity=2.00000000000000000001",
        "side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1",
        "side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1&quantity=2&%71uantity=2",
        "side=BUY&type=LIMIT&symbol=OTHER&price=47000.1&quantity=2",
    ] {
        let (mut ex, r) = fixture("binance", body);
        let order = r
            .limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
            .unwrap();
        let result = order.submit(&mut ex, json!({}).into()).await;
        assert!(
            matches!(result, Err(SubmitError::NotSent(Reject::WireMismatch))),
            "{result:?}"
        );
        assert_eq!(ex.calls, 1);
        assert!(matches!(ex.last_request_url, Value::Null));
    }
}

#[tokio::test]
async fn signed_json_is_compared_without_float_decoding() {
    for (body, ok) in [
        (
            r#"{"contract":"BTCUSDT","price":"47000.10","size":-9007199254740993}"#,
            true,
        ),
        (
            r#"{"contract":"BTCUSDT","price":"47000.1","size":-9007199254740992}"#,
            false,
        ),
        (
            r#"{"contract":"BTCUSDT","price":"47000.1","size":9007199254740993}"#,
            false,
        ),
        (
            r#"{"contract":"BTCUSDT","price":"47000.1","size":-2,"size":-9007199254740993}"#,
            false,
        ),
    ] {
        let (mut ex, r) = fixture("gate", body);
        ex.url = "https://offline.invalid/api/v4/futures/usdt/orders".into();
        ex.params =
            json!({"contract":"BTCUSDT","price":"47000.10","size":-9007199254740993i64}).into();
        let order = r
            .limit(
                "gate",
                Side::Sell,
                "9007199254740993",
                Unit::Contracts,
                "47000.1",
            )
            .unwrap();
        let result = order.submit(&mut ex, json!({}).into()).await;
        if ok {
            assert!(result.is_ok(), "{result:?}");
        } else {
            assert!(
                matches!(result, Err(SubmitError::NotSent(Reject::WireMismatch))),
                "{result:?}"
            );
            assert!(matches!(ex.last_request_url, Value::Null));
        }
    }
}

#[tokio::test]
async fn after_handoff_no_replay_and_no_false_not_sent() {
    let (mut ex, r) = fixture("binance", GOOD);
    ex.replay = true;
    let order = r
        .limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
        .unwrap();
    assert!(matches!(
        order.submit(&mut ex, json!({}).into()).await,
        Err(SubmitError::Dispatched(_))
    ));
    assert_eq!(ex.calls, 1);
    assert_eq!(ex.last_request_body.as_str(), Some(GOOD));
}

#[tokio::test]
async fn non_tick_precision_is_rejected_before_signing() {
    let (mut ex, r) = fixture("binance", GOOD);
    ex.precisionMode = Value::Int(ccxt::runtime::DECIMAL_PLACES);
    let order = r
        .limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
        .unwrap();
    assert!(matches!(
        order.submit(&mut ex, json!({}).into()).await,
        Err(SubmitError::NotSent(Reject::Unsupported))
    ));
    assert_eq!(ex.calls, 0);
}

#[tokio::test]
async fn pm_instructions_must_survive_signing() {
    let wanted="side=BUY&type=LIMIT&symbol=BTCUSDT&price=47000.1&quantity=2&timeInForce=GTX&reduceOnly=true&newClientOrderId=pm01";
    for body in [
        wanted.replace("reduceOnly=true", "reduceOnly=false"),
        wanted.replace("&reduceOnly=true", ""),
        wanted.replace("side=BUY", "side=SELL"),
        wanted.replace("timeInForce=GTX", "timeInForce=GTC"),
        wanted.replace("pm01", "pm02"),
        wanted.replace("type=LIMIT", "type=MARKET"),
        format!("{wanted}&positionSide=LONG"),
        format!("{wanted}&closePosition=true"),
    ] {
        let (mut ex, r) = fixture("binance", &body);
        ex.url = "https://offline.invalid/papi/v1/um/order".into();
        ex.params =
            json!({"symbol":"BTCUSDT","price":"47000.1","quantity":"2","type":"LIMIT","side":"BUY",
            "timeInForce":"GTX","reduceOnly":true,"newClientOrderId":"pm01"})
            .into();
        let params = json!({"portfolioMargin":true,"reduceOnly":true,"timeInForce":"GTX","clientOrderId":"pm01"});
        let result = r
            .limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
            .unwrap()
            .submit(&mut ex, params.into())
            .await;
        assert!(matches!(
            result,
            Err(SubmitError::NotSent(Reject::WireMismatch))
        ));
        assert_eq!(ex.calls, 1);
        assert!(matches!(ex.last_request_url, Value::Null));
    }
}

#[tokio::test]
async fn pm_cannot_fall_back_to_fapi_or_mix_position_modes() {
    let (mut ex, r) = fixture("binance", GOOD);
    let intent = || {
        r.limit("binance", Side::Buy, "2", Unit::Base, "47000.1")
            .unwrap()
    };
    assert!(matches!(
        intent()
            .submit(
                &mut ex,
                json!({"reduceOnly":true,"positionSide":"SHORT"}).into()
            )
            .await,
        Err(SubmitError::NotSent(Reject::InvalidParams))
    ));
    assert_eq!(ex.calls, 0);
    assert!(matches!(
        intent()
            .submit(&mut ex, json!({"portfolioMargin":true}).into())
            .await,
        Err(SubmitError::NotSent(Reject::UnexpectedRequest))
    ));
    assert_eq!(ex.calls, 1);
    assert!(matches!(ex.last_request_url, Value::Null));
}
