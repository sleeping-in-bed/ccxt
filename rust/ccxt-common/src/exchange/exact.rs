//! Opt-in, fail-closed submission of linear perpetual orders.
//! Parse an authoritative market record before its decimal tokens become f64.
//! Ordinary CCXT methods retain their existing signatures and behaviour.
pub(super) mod catalog;
mod decimal;
mod native;
mod reduction;
mod wire;
pub use catalog::{MarketCatalog, MarketTime};
pub use reduction::{ShortMode, ShortReduction};

use crate::{exchange_generated::ExchangeBase, ExchangeError, Value};
pub use decimal::Decimal;
use serde::Deserialize;
use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Base,
    Contracts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    InvalidDecimal,
    ReferenceRequired,
    InvalidMarket,
    Unsupported,
    OffStep,
    OutsideLimits,
    PrecisionLoss,
    MarketChanged,
    InvalidParams,
    UnexpectedRequest,
    WireMismatch,
    PreparationFailed,
}

/// Only NotSent proves that the order never reached the HTTP transport.
/// A transport or response failure after handoff must be reconciled by the caller.
#[derive(Debug)]
pub enum SubmitError {
    NotSent(Reject),
    Dispatched(ExchangeError),
}

#[derive(Debug, Clone, Deserialize)]
struct Precision {
    price: Decimal,
    amount: Decimal,
}

#[derive(Default, Debug, Clone, Deserialize)]
pub struct Range {
    min: Option<Decimal>,
    max: Option<Decimal>,
}

impl Range {
    pub fn min(&self) -> Option<&Decimal> {
        self.min.as_ref()
    }
    pub fn max(&self) -> Option<&Decimal> {
        self.max.as_ref()
    }

    fn matches(&self, raw: &Value) -> bool {
        agrees(raw.at("min"), self.min.as_ref()) && agrees(raw.at("max"), self.max.as_ref())
    }

    fn check(&self, value: &Decimal) -> Result<(), Reject> {
        if self.min.as_ref().is_some_and(|x| value < x)
            || self.max.as_ref().is_some_and(|x| value > x)
        {
            return Err(Reject::OutsideLimits);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
struct Limits {
    amount: Range,
    price: Range,
    cost: Range,
}

/// A CCXT-shaped market with original decimal strings or original JSON number
/// tokens. Never rebuild this record by serializing a float-based Market.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketRules {
    id: String,
    symbol: String,
    swap: bool,
    linear: bool,
    inverse: bool,
    active: Option<bool>,
    contract_size: Decimal,
    precision: Precision,
    limits: Limits,
    #[serde(skip)]
    source: Option<catalog::Source>,
}

// A typed market can only be a consistency check. A float must never be
// used as the source of the tick, multiplier or limit on an exact order.
fn agrees(raw: &Value, expected: Option<&Decimal>) -> bool {
    match (raw, expected) {
        (Value::Null, None) => true,
        (Value::Float(n), Some(d)) => {
            n.is_finite() && d.to_string().parse::<f64>().ok() == Some(*n)
        }
        (Value::Str(_) | Value::Int(_), Some(d)) => {
            raw.to_string().parse::<Decimal>().as_ref() == Ok(d)
        }
        _ => false,
    }
}

impl MarketRules {
    fn check_raw(&self, raw: &Value) -> Result<(), Reject> {
        let precision = raw.at("precision");
        let limits = raw.at("limits");
        if !agrees(raw.at("contractSize"), Some(self.contract_size()))
            || !agrees(precision.at("price"), Some(self.price_tick()))
            || !agrees(precision.at("amount"), Some(self.amount_step()))
            || !self.limits.amount.matches(limits.at("amount"))
            || !self.limits.price.matches(limits.at("price"))
            || !self.limits.cost.matches(limits.at("cost"))
        {
            return Err(Reject::MarketChanged);
        }
        Ok(())
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, Reject> {
        serde_json::from_slice(bytes).map_err(|_| Reject::InvalidMarket)
    }

    /// Use an existing catalog entry only when all relevant fields still
    /// contain strings or integers. Otherwise use the original decimal feed.
    pub fn from_market(market: &crate::types::Market) -> Result<Self, Reject> {
        let raw = &market.raw;
        let precision = raw.at("precision");
        let limits = raw.at("limits");
        let is_float = |value: &Value| matches!(value, Value::Float(_));
        if is_float(raw.at("contractSize"))
            || is_float(precision.at("amount"))
            || is_float(precision.at("price"))
            || ["amount", "price", "cost"]
                .iter()
                .any(|k| is_float(limits.at(k).at("min")) || is_float(limits.at(k).at("max")))
        {
            return Err(Reject::PrecisionLoss);
        }
        Self::from_json(serde_json::Value::from(raw).to_string().as_bytes())
    }

    pub fn amount_limits(&self) -> &Range {
        &self.limits.amount
    }
    pub fn price_limits(&self) -> &Range {
        &self.limits.price
    }
    pub fn cost_limits(&self) -> &Range {
        &self.limits.cost
    }
    pub fn market_time(&self) -> Option<MarketTime> {
        self.source.as_ref().map(|s| s.time)
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }
    pub fn market_id(&self) -> &str {
        &self.id
    }
    pub fn amount_step(&self) -> &Decimal {
        &self.precision.amount
    }
    pub fn price_tick(&self) -> &Decimal {
        &self.precision.price
    }
    pub fn contract_size(&self) -> &Decimal {
        &self.contract_size
    }

    /// Validate the caller's original units and prices, without rounding to a
    /// valid order. Native size is in whole contracts on the contract venues.
    pub fn limit(
        &self,
        venue: &str,
        side: Side,
        quantity: &str,
        unit: Unit,
        price: &str,
    ) -> Result<LimitOrder, Reject> {
        self.checked_limit(venue, side, quantity, unit, price, false)
    }

    fn checked_limit(
        &self,
        venue: &str,
        side: Side,
        quantity: &str,
        unit: Unit,
        price: &str,
        exempt_min: bool,
    ) -> Result<LimitOrder, Reject> {
        if !self.swap
            || !self.linear
            || self.inverse
            || self.active == Some(false)
            || self.id.is_empty()
            || self.symbol.is_empty()
            || self.contract_size.zero()
        {
            return Err(Reject::InvalidMarket);
        }
        let venue = wire::Venue::parse(venue)?;
        if self.source.as_ref().is_some_and(|s| s.venue != venue) {
            return Err(Reject::MarketChanged);
        }
        let price: Decimal = price.parse()?;
        let requested: Decimal = quantity.parse()?;
        if price.zero() || requested.zero() {
            return Err(Reject::InvalidDecimal);
        }
        let amount = match (venue.unit(), unit) {
            (Unit::Base, Unit::Base) if self.contract_size.one() => requested,
            (Unit::Contracts, Unit::Base) => requested.units(&self.contract_size)?,
            (Unit::Contracts, Unit::Contracts) if requested.integer() => requested,
            _ => return Err(Reject::Unsupported),
        };
        amount.units(self.amount_step())?;
        price.units(self.price_tick())?;
        let notional = amount.times(&self.contract_size).times(&price);
        self.limits.amount.check(&amount)?;
        self.limits.price.check(&price)?;
        if exempt_min {
            if self
                .limits
                .cost
                .max
                .as_ref()
                .is_some_and(|max| &notional > max)
            {
                return Err(Reject::OutsideLimits);
            }
        } else {
            self.limits.cost.check(&notional)?;
        }
        Ok(LimitOrder {
            venue,
            rules: self.clone(),
            side,
            amount,
            price,
            notional,
        })
    }
}

#[derive(Debug)]
pub struct LimitOrder {
    venue: wire::Venue,
    rules: MarketRules,
    side: Side,
    amount: Decimal,
    price: Decimal,
    notional: Decimal,
}

impl LimitOrder {
    pub fn amount(&self) -> &Decimal {
        &self.amount
    }
    pub fn price(&self) -> &Decimal {
        &self.price
    }
    pub fn notional(&self) -> &Decimal {
        &self.notional
    }
    pub fn unit(&self) -> Unit {
        self.venue.unit()
    }

    /// Consume the checked intent. No request is retried. Params are CCXT
    /// options, never a way to override the protected order fields.
    pub async fn submit<T: ExchangeBase>(
        self,
        ex: &mut T,
        params: Value,
    ) -> Result<Value, SubmitError> {
        self.into_order().submit(ex, params).await
    }
    fn into_order(self) -> Order {
        Order {
            venue: self.venue,
            rules: self.rules,
            side: self.side,
            amount: self.amount,
            price: Some(self.price),
        }
    }
}

#[derive(Debug)]
struct Order {
    venue: wire::Venue,
    rules: MarketRules,
    side: Side,
    amount: Decimal,
    price: Option<Decimal>,
}
impl Order {
    fn check_market<T: ExchangeBase>(&self, ex: &T, params: &Value) -> Result<(), Reject> {
        // These rules encode tick sizes. Decimal-place counts and significant
        // digits require different validation and must not be interpreted as steps.
        if ex.precisionMode.as_i64() != Some(crate::runtime::TICK_SIZE) {
            return Err(Reject::Unsupported);
        }
        if ex.id.as_str().map(wire::Venue::parse) != Some(Ok(self.venue)) {
            return Err(Reject::MarketChanged);
        }
        let r = &self.rules;
        if let Some(source) = &r.source {
            source.check(ex)?;
        }
        let market = ExchangeBase::market(ex, &r.symbol).map_err(|_| Reject::MarketChanged)?;
        if market.symbol != r.symbol
            || market.id.as_deref() != Some(r.id.as_str())
            || !market.swap
            || market.linear != Some(true)
            || market.inverse != Some(false)
            || market.active == Some(false)
        {
            return Err(Reject::MarketChanged);
        }
        if r.source.is_some() && self.venue == wire::Venue::Binance {
            let info = market.raw.at("info");
            let allows = |key: &str, name: &str| {
                info.at(key)
                    .as_array()
                    .is_some_and(|list| list.iter().any(|v| v.as_str() == Some(name)))
            };
            let kind = if self.price.is_some() {
                "LIMIT"
            } else {
                "MARKET"
            };
            let tif = params.at("timeInForce").as_str();
            if market.active != Some(true)
                || !allows("orderTypes", kind)
                || tif.is_some_and(|t| !allows("timeInForce", if t == "PO" { "GTX" } else { t }))
            {
                return Err(Reject::Unsupported);
            }
        }
        r.check_raw(&market.raw)
    }

    async fn submit<T: ExchangeBase>(
        self,
        ex: &mut T,
        params: Value,
    ) -> Result<Value, SubmitError> {
        self.check_market(ex, &params)
            .map_err(SubmitError::NotSent)?;
        let Some(fields) = params.as_map() else {
            return Err(SubmitError::NotSent(Reject::InvalidParams));
        };
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "timeInForce"
                    | "clientOrderId"
                    | "hedged"
                    | "positionIdx"
                    | "positionSide"
                    | "posSide"
                    | "reduceOnly"
                    | "marginMode"
                    | "leverage"
                    | "portfolioMargin"
                    | "papi"
                    | "nonce"
            )
        }) {
            return Err(SubmitError::NotSent(Reject::InvalidParams));
        }
        let amount = self.amount.projection().map_err(SubmitError::NotSent)?;
        let price = self
            .price
            .as_ref()
            .map(Decimal::projection)
            .transpose()
            .map_err(SubmitError::NotSent)?;
        let instructions = wire::Instructions::new(&self, &params).map_err(SubmitError::NotSent)?;
        let args = [
            Value::from(self.rules.symbol.clone()),
            Value::from(if price.is_some() { "limit" } else { "market" }),
            Value::from(if self.side == Side::Buy {
                "buy"
            } else {
                "sell"
            }),
            Value::Float(amount),
            price.map_or(Value::Null, Value::Float),
            params,
        ];
        let attempt = Attempt {
            order: self,
            instructions,
            stage: Cell::new(Stage::Preparing),
        };
        ACTIVE
            .scope(attempt, async move {
                let result =
                    crate::runtime::call_typed(ex.call_dynamic("create_order", &args)).await;
                match ACTIVE.with(|a| a.stage.get()) {
                    Stage::Dispatched if matches!(result, Ok(Value::Null)) => {
                        Err(SubmitError::Dispatched(ExchangeError::new(
                            "EmptyResponse",
                            "no usable order response",
                        )))
                    }
                    Stage::Dispatched => result.map_err(SubmitError::Dispatched),
                    Stage::Rejected(reason) => Err(SubmitError::NotSent(reason)),
                    _ => Err(SubmitError::NotSent(Reject::PreparationFailed)),
                }
            })
            .await
    }
}

#[derive(Clone, Copy)]
enum Stage {
    Preparing,
    Reading,
    Checked,
    Dispatched,
    Rejected(Reject),
}
struct Attempt {
    order: Order,
    instructions: wire::Instructions,
    stage: Cell<Stage>,
}

// An async scope follows task migration and disappears on cancellation. It
// cannot leave an armed guard on a pooled exchange or leak into another order.
tokio::task_local! { static ACTIVE: Attempt; }

pub(crate) enum Field {
    Price,
    Amount,
}

/// Called only at the base price/amount formatting sites. The projection
/// identifies the original scalar in the legacy ABI, never its decimal value.
pub(crate) fn render(symbol: Option<&str>, field: Field, value: &Value) -> Option<String> {
    ACTIVE
        .try_with(|a| {
            let expected = match field {
                Field::Price => a.order.price.as_ref()?,
                Field::Amount => &a.order.amount,
            };
            if symbol != Some(a.order.rules.symbol.as_str())
                || value.as_f64() != Some(expected.projection().ok()?)
            {
                return None;
            }
            Some(expected.to_string())
        })
        .ok()
        .flatten()
}

pub(super) fn guarded() -> bool {
    ACTIVE.try_with(|_| ()).is_ok()
}

fn check(verify: impl FnOnce(&Attempt) -> Result<Stage, Reject>) -> crate::Result<()> {
    ACTIVE
        .try_with(|a| match verify(a) {
            Ok(stage) => {
                a.stage.set(stage);
                Ok(())
            }
            Err(reason) => {
                if !matches!(a.stage.get(), Stage::Dispatched | Stage::Rejected(_)) {
                    a.stage.set(Stage::Rejected(reason));
                }
                Err(ExchangeError::new(
                    "ExactOrderRejected",
                    "order failed pre-dispatch validation",
                ))
            }
        })
        .unwrap_or(Ok(()))
}

pub(super) fn before_sign(method: &str, params: &Value) -> crate::Result<()> {
    check(|a| {
        if !matches!(a.stage.get(), Stage::Preparing) {
            return Err(Reject::UnexpectedRequest);
        }
        // Cold Gate and Bybit adapters may read account mode before creating
        // the order. Such reads are not evidence that the order was handed off.
        if method == "GET" && matches!(a.order.venue, wire::Venue::Gate | wire::Venue::Bybit) {
            return Ok(Stage::Reading);
        }
        if method != "POST" {
            return Err(Reject::UnexpectedRequest);
        }
        a.check_params(params)?;
        Ok(Stage::Checked)
    })
}

pub(super) fn before_transport(method: &str, url: &str, body: Option<&str>) -> crate::Result<()> {
    check(|a| {
        if matches!(a.stage.get(), Stage::Reading)
            && method == "GET"
            && body.unwrap_or_default().is_empty()
            && a.order.venue.account_read(url)
        {
            return Ok(Stage::Preparing);
        }
        if !matches!(a.stage.get(), Stage::Checked) || method != "POST" {
            return Err(Reject::UnexpectedRequest);
        }
        a.check_wire(url, body)?;
        Ok(Stage::Dispatched)
    })
}
