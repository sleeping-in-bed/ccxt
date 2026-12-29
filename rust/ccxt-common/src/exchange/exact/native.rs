//! The public swap routes and decimal fields used by the corresponding CCXT
//! parseMarket adapters. Limit orders only, except for Binance PM reductions.
//! Missing rules are never reconstructed from precision already cast to f64.
use super::{wire::Venue, Decimal, Limits, MarketTime, Precision, Range, Reject};
use serde::{
    de::{MapAccess, Visitor},
    Deserializer,
};
use serde_json::value::RawValue;
use std::{collections::HashMap, fmt};
use Venue::*;

type Checked<T> = Result<T, Reject>;
use Reject::InvalidMarket as Bad;

pub(super) fn instruments(venue: Venue, url: &str) -> bool {
    let Ok(url) = url::Url::parse(url) else {
        return false;
    };
    if url.scheme() != "https" {
        return false;
    }
    let query = |key: &str, val: &str| url.query_pairs().any(|(k, v)| k == key && v == val);
    match (venue, url.path()) {
        (Binance, "/fapi/v1/exchangeInfo")
        | (Aster, "/fapi/v3/exchangeInfo")
        | (Gate, "/api/v4/futures/usdt/contracts")
        | (Kucoin, "/api/v1/contracts/active")
        | (Mexc, "/api/v1/contract/detail")
        | (Bingx, "/openApi/swap/v2/quote/contracts") => true,
        (Bybit, "/v5/market/instruments-info") => {
            query("category", "linear") && !query("status", "PreLaunch")
        }
        (Okx, "/api/v5/public/instruments") => query("instType", "SWAP"),
        (Bitget, "/api/v2/mix/market/contracts") => query("productType", "USDT-FUTURES"),
        _ => false,
    }
}

#[derive(Clone, Debug)]
pub(super) struct MarketLot {
    pub step: Decimal,
    pub range: Range,
    pub check_min: bool,
    pub check_max: bool,
}
impl MarketLot {
    fn parse(row: &Row<'_>, check_min: bool, check_max: bool) -> Checked<Self> {
        let step = row.number("stepSize")?;
        let min = row.number("minQty")?;
        let max = row.number("maxQty")?;
        if step.zero() || max.zero() || min > max {
            return Err(Bad);
        }
        Ok(Self {
            step,
            range: Range {
                min: Some(min),
                max: Some(max),
            },
            check_min,
            check_max,
        })
    }
}
pub(super) struct Instrument {
    pub time: MarketTime,
    pub precision: Precision,
    pub size: Decimal,
    pub limits: Limits,
    pub market: Option<MarketLot>,
}

// Borrow unmodified number tokens, including exponents and trailing zeroes.
// Reject duplicate JSON keys rather than choosing one of two conflicting rules.
struct Row<'a>(HashMap<&'a str, &'a RawValue>);
struct Object;
impl<'a> Visitor<'a> for Object {
    type Value = Row<'a>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a market object")
    }
    fn visit_map<M: MapAccess<'a>>(self, mut map: M) -> Result<Row<'a>, M::Error> {
        let mut fields = HashMap::new();
        while let Some((k, v)) = map.next_entry::<&str, &RawValue>()? {
            if fields.insert(k, v).is_some() {
                return Err(serde::de::Error::custom("duplicate rule"));
            }
        }
        Ok(Row(fields))
    }
}
impl<'a> Row<'a> {
    fn parse(text: &'a str) -> Checked<Self> {
        let mut d = serde_json::Deserializer::from_str(text);
        let row = (&mut d).deserialize_map(Object).map_err(|_| Bad)?;
        d.end().map_err(|_| Bad)?;
        Ok(row)
    }
    fn raw(&self, k: &str) -> Checked<&'a str> {
        self.0.get(k).map(|v| v.get()).ok_or(Bad)
    }
    fn child(&self, k: &str) -> Checked<Self> {
        Self::parse(self.raw(k)?)
    }
    fn token(&self, k: &str) -> Option<&'a str> {
        let text = self.raw(k).ok()?;
        if text == "null" {
            return None;
        }
        Some(
            text.strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(text),
        )
    }
    fn optional(&self, keys: &[&str]) -> Checked<Option<Decimal>> {
        keys.iter()
            .find_map(|k| self.token(k))
            .map(str::parse)
            .transpose()
    }
    fn number(&self, k: &str) -> Checked<Decimal> {
        self.optional(&[k])?.ok_or(Bad)
    }
    fn bounds(&self, min: &str, max: &str) -> Checked<Range> {
        Ok(Range {
            min: self.optional(&[min])?,
            max: self.optional(&[max])?,
        })
    }
    fn places(&self, k: &str) -> Checked<u32> {
        self.token(k)
            .and_then(|s| s.parse().ok())
            .filter(|&n| n <= 128)
            .ok_or(Bad)
    }
    fn tick(&self, key: &str, places: &str) -> Checked<Decimal> {
        match self.optional(&[key])? {
            Some(n) => Ok(n),
            None => format!("1e-{}", self.places(places)?).parse(),
        }
    }
    fn scaled(&self, key: &str, places: &str) -> Checked<Decimal> {
        // Bitget's end step is a coefficient whose existing decimal places
        // count towards the declared precision (including trailing zeros).
        let s = self.token(key).ok_or(Bad)?;
        if s.contains(['e', 'E']) {
            return Err(Bad);
        }
        let current = s.split_once('.').map_or(0, |(_, f)| f.len() as u32);
        let shift = self.places(places)?.saturating_sub(current);
        format!("{s}e-{shift}").parse()
    }
}
fn page(venue: Venue, body: &str) -> Checked<(&str, Option<i64>)> {
    if venue == Gate {
        return Ok((body, None));
    }
    let root = Row::parse(body)?;
    let (rows, time) = match venue {
        Binance | Aster => (root.raw("symbols")?, root.token("serverTime")),
        Bybit => (root.child("result")?.raw("list")?, root.token("time")),
        Bitget => (root.raw("data")?, root.token("requestTime")),
        _ => (root.raw("data")?, None),
    };
    let timestamp = time
        .map(|s| s.parse::<i64>().map_err(|_| Bad))
        .transpose()?;
    Ok((rows, timestamp.filter(|n| *n > 0)))
}
pub(super) fn collect(
    venue: Venue,
    body: &str,
    received_at_ms: i64,
    out: &mut HashMap<String, Checked<Instrument>>,
) {
    let Ok((array, exchange_time_ms)) = page(venue, body) else {
        return;
    };
    let Ok(rows) = serde_json::from_str::<Vec<&RawValue>>(array) else {
        return;
    };
    let time = MarketTime {
        received_at_ms,
        exchange_time_ms,
    };
    let key = match venue {
        Gate => "name",
        Okx => "instId",
        _ => "symbol",
    };
    for item in rows {
        let Ok(row) = Row::parse(item.get()) else {
            continue;
        };
        let Some(id) = row.token(key) else {
            continue;
        };
        out.entry(id.to_owned())
            .and_modify(|old| *old = Err(Bad))
            .or_insert_with(|| parse(venue, &row, time));
    }
}
fn parse(venue: Venue, r: &Row<'_>, time: MarketTime) -> Checked<Instrument> {
    // For these linear adapters native quantities are explicitly in base
    // units. Never default a contract-denominated instrument to unit size.
    let base_unit = || "1".parse::<Decimal>();
    let mut price = Range::default();
    let mut cost = Range::default();
    let mut market = None;
    let (size, tick, step, amount) = match venue {
        Binance | Aster => {
            if r.token("contractType") != Some("PERPETUAL")
                || r.token("marginAsset") != r.token("quoteAsset")
            {
                return Err(Bad);
            }
            let mut filters = HashMap::new();
            for raw in serde_json::from_str::<Vec<&RawValue>>(r.raw("filters")?).map_err(|_| Bad)? {
                let f = Row::parse(raw.get())?;
                if filters
                    .insert(f.token("filterType").ok_or(Bad)?, f)
                    .is_some()
                {
                    return Err(Bad);
                }
            }
            let p = filters.get("PRICE_FILTER").ok_or(Bad)?;
            let q = filters.get("LOT_SIZE").ok_or(Bad)?;
            price = p.bounds("minPrice", "maxPrice")?;
            cost = r.bounds("minNotional", "maxNotional")?;
            let mut mark_supported = true;
            let mut check_min = cost.min.is_some();
            let mut check_max = cost.max.is_some();
            for key in ["MIN_NOTIONAL", "NOTIONAL", "MAX_NOTIONAL"] {
                if let Some(f) = filters.get(key) {
                    // A rolling average cannot be checked with a current mark.
                    mark_supported &= matches!(f.token("avgPriceMins"), None | Some("0"));
                    if key != "MAX_NOTIONAL" {
                        let min = f.optional(&["minNotional", "notional"])?.ok_or(Bad)?;
                        if cost.min.as_ref().is_some_and(|n| *n != min) {
                            return Err(Bad);
                        }
                        cost.min = Some(min);
                        check_min = f.token("applyMinToMarket").or(f.token("applyToMarket"))
                            != Some("false");
                    }
                    if key != "MIN_NOTIONAL" || f.token("maxNotional").is_some() {
                        let max = f.number("maxNotional")?;
                        if cost.max.as_ref().is_some_and(|n| *n != max) {
                            return Err(Bad);
                        }
                        cost.max = Some(max);
                        check_max = f.token("applyMaxToMarket") != Some("false");
                    }
                }
            }
            if venue == Binance
                && mark_supported
                && r.raw("orderTypes")
                    .ok()
                    .and_then(|v| serde_json::from_str::<Vec<&str>>(v).ok())
                    .is_some_and(|types| types.contains(&"MARKET"))
            {
                let m = filters.get("MARKET_LOT_SIZE").unwrap_or(q);
                // An explicit but incomplete MARKET_LOT_SIZE disables only
                // market execution. Never silently borrow the limit lot.
                market = MarketLot::parse(m, check_min, check_max).ok();
            }
            (
                r.optional(&["contractSize", "unit"])?
                    .unwrap_or(base_unit()?),
                p.number("tickSize")?,
                q.number("stepSize")?,
                q.bounds("minQty", "maxQty")?,
            )
        }
        Bybit => {
            if r.token("contractType") != Some("LinearPerpetual") {
                return Err(Bad);
            }
            let p = r.child("priceFilter")?;
            let q = r.child("lotSizeFilter")?;
            price = p.bounds("minPrice", "maxPrice")?;
            cost.min = q.optional(&["minNotionalValue"])?;
            let limits = Range {
                min: q.optional(&["minTradingQty", "minOrderQty"])?,
                max: q.optional(&["maxTradingQty", "maxOrderQty"])?,
            };
            (
                base_unit()?,
                p.number("tickSize")?,
                q.number("qtyStep")?,
                limits,
            )
        }
        Gate => {
            let mark = r.number("mark_price")?;
            let deviation = r.number("order_price_deviate")?.to_string();
            let low: Decimal = crate::precise::string_sub("1", &deviation)
                .ok_or(Bad)?
                .parse()?;
            let high: Decimal = crate::precise::string_add("1", &deviation)
                .ok_or(Bad)?
                .parse()?;
            price = Range {
                min: Some(low.times(&mark)),
                max: Some(high.times(&mark)),
            };
            let step = match r.token("enable_decimal") {
                Some("true") => r.number("order_size_min")?,
                None | Some("false") => base_unit()?,
                _ => return Err(Bad),
            };
            (
                r.number("quanto_multiplier")?,
                r.number("order_price_round")?,
                step,
                r.bounds("order_size_min", "order_size_max")?,
            )
        }
        Okx => {
            if r.token("ctType") != Some("linear") || r.token("instType") != Some("SWAP") {
                return Err(Bad);
            }
            (
                r.number("ctVal")?,
                r.number("tickSz")?,
                r.number("lotSz")?,
                r.bounds("minSz", "maxLmtSz")?,
            )
        }
        Kucoin => {
            let tick = r.number("tickSize")?;
            price = Range {
                min: Some(tick.clone()),
                max: Some(r.number("maxPrice")?),
            };
            cost = r.bounds("quoteMinSize", "quoteMaxSize")?;
            let lot = r.number("lotSize")?;
            let limits = Range {
                min: Some(lot.clone()),
                max: r.optional(&["maxOrderQty", "baseMaxSize"])?,
            };
            (r.number("multiplier")?, tick, lot, limits)
        }
        Mexc => (
            r.number("contractSize")?,
            r.number("priceUnit")?,
            r.number("volUnit")?,
            r.bounds("minVol", "maxVol")?,
        ),
        Bingx => {
            cost = Range {
                min: r.optional(&["minNotional", "tradeMinUSDT", "minTradeValue"])?,
                max: r.optional(&["maxNotional"])?,
            };
            let limits = Range {
                min: r.optional(&["minQty", "tradeMinQuantity"])?,
                max: None,
            };
            (
                base_unit()?,
                r.tick("tickSize", "pricePrecision")?,
                r.tick("stepSize", "quantityPrecision")?,
                limits,
            )
        }
        Bitget => {
            if r.token("symbolType") != Some("perpetual") {
                return Err(Bad);
            }
            cost.min = r.optional(&["minTradeUSDT"])?;
            let limits = Range {
                min: r.optional(&["minTradeNum", "minTradeAmount"])?,
                max: r.optional(&["maxTradeAmount"])?,
            };
            (
                base_unit()?,
                r.scaled("priceEndStep", "pricePlace")?,
                r.scaled("sizeMultiplier", "volumePlace")?,
                limits,
            )
        }
    };
    if size.zero()
        || tick.zero()
        || step.zero()
        || amount.min.is_none()
        || [&price, &cost, &amount]
            .iter()
            .any(|r| matches!((&r.min,&r.max),(Some(a),Some(b)) if a>b))
    {
        return Err(Bad);
    }
    Ok(Instrument {
        size,
        precision: Precision {
            price: tick,
            amount: step,
        },
        limits: Limits {
            price,
            amount,
            cost,
        },
        time,
        market,
    })
}
