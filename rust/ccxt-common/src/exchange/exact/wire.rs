//! Check the actual order shape, including the exact number tokens of a
//! signed JSON body. No substring matching or float re-serialization here.
use super::{Attempt, Decimal, Order, Reject, Side, Unit};
use crate::Value;
use serde::{
    de::{MapAccess, Visitor},
    Deserializer,
};
use serde_json::value::RawValue;
use std::{collections::HashMap, fmt};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Venue {
    Binance,
    Aster,
    Bingx,
    Bybit,
    Bitget,
    Gate,
    Kucoin,
    Mexc,
    Okx,
}
use Venue::*;

impl Venue {
    pub(super) fn parse(name: &str) -> Result<Self, Reject> {
        match name {
            "binance" => Ok(Binance),
            "aster" => Ok(Aster),
            "bingx" => Ok(Bingx),
            "bybit" => Ok(Bybit),
            "bitget" => Ok(Bitget),
            "gate" => Ok(Gate),
            "kucoinfutures" => Ok(Kucoin),
            "mexc" => Ok(Mexc),
            "okx" => Ok(Okx),
            _ => Err(Reject::Unsupported),
        }
    }
    pub(super) fn unit(self) -> Unit {
        match self {
            Gate | Kucoin | Mexc | Okx => Unit::Contracts,
            _ => Unit::Base,
        }
    }
    pub(super) fn account_read(self, raw: &str) -> bool {
        let Ok(url) = Url::parse(raw) else {
            return false;
        };
        url.scheme() == "https"
            && matches!(
                (self, url.path()),
                (Gate, "/api/v4/account/detail")
                    | (Bybit, "/v5/user/query-api" | "/v5/account/info")
            )
    }
    fn endpoint(self, path: &str) -> bool {
        match self {
            Binance => matches!(path, "/fapi/v1/order" | "/papi/v1/um/order"),
            Aster => path == "/fapi/v3/order",
            Bingx => path == "/openApi/swap/v2/trade/order",
            Bybit => path == "/v5/order/create",
            Bitget => path == "/api/v2/mix/order/place-order",
            Gate => path == "/api/v4/futures/usdt/orders",
            Kucoin => path == "/api/v1/orders",
            Mexc => path == "/api/v1/private/order/create",
            Okx => matches!(path, "/api/v5/trade/order" | "/api/v5/trade/batch-orders"),
        }
    }
    fn keys(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Binance | Aster | Bingx => ("symbol", "quantity", "price"),
            Bybit => ("symbol", "qty", "price"),
            Bitget | Kucoin => ("symbol", "size", "price"),
            Gate => ("contract", "size", "price"),
            Mexc => ("symbol", "vol", "price"),
            Okx => ("instId", "sz", "px"),
        }
    }
}

#[derive(Default)]
struct Fields(HashMap<String, String>);

impl Fields {
    fn put(&mut self, key: String, value: String) -> Result<(), Reject> {
        if self.0.insert(key, value).is_some() {
            return Err(Reject::WireMismatch);
        }
        Ok(())
    }
    fn get(&self, key: &str) -> Result<&str, Reject> {
        self.0
            .get(key)
            .map(String::as_str)
            .ok_or(Reject::WireMismatch)
    }
    fn form(&mut self, text: &str) -> Result<(), Reject> {
        for (key, v) in url::form_urlencoded::parse(text.as_bytes()) {
            self.put(key.into_owned(), v.into_owned())?;
        }
        Ok(())
    }
    fn json(&mut self, text: &str, batch: bool) -> Result<(), Reject> {
        let text = if batch {
            let [raw] =
                serde_json::from_str::<[&RawValue; 1]>(text).map_err(|_| Reject::WireMismatch)?;
            raw.get()
        } else {
            text
        };
        let mut decoder = serde_json::Deserializer::from_str(text);
        (&mut decoder)
            .deserialize_map(self)
            .map_err(|_| Reject::WireMismatch)?;
        decoder.end().map_err(|_| Reject::WireMismatch)
    }
}

impl<'de> Visitor<'de> for &mut Fields {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a single order")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        while let Some((key, value)) = map.next_entry::<String, &RawValue>()? {
            let token = value.get();
            let text = if token.starts_with('"') {
                serde_json::from_str::<String>(token).map_err(serde::de::Error::custom)?
            } else {
                token.to_owned()
            };
            self.put(key, text)
                .map_err(|_| serde::de::Error::custom("duplicate order field"))?;
        }
        Ok(())
    }
}

pub(super) struct Instructions {
    pm: Option<bool>,
    reduce: bool,
    hedge: bool,
    position: Option<String>,
    tif: Option<String>,
    client: Option<String>,
}
impl Instructions {
    pub(super) fn new(order: &Order, p: &Value) -> Result<Self, Reject> {
        let flag = |name: &str| match p.at(name) {
            Value::Null => Ok(None),
            Value::Bool(v) => Ok(Some(*v)),
            _ => Err(Reject::InvalidParams),
        };
        let text = |name: &str| match p.at(name) {
            Value::Null => Ok(None),
            Value::Str(v) => Ok(Some(v.to_string())),
            _ => Err(Reject::InvalidParams),
        };
        let pm = match (flag("portfolioMargin")?, flag("papi")?) {
            (Some(_), Some(_)) => return Err(Reject::InvalidParams),
            (a, b) => a.or(b),
        };
        let reduce = flag("reduceOnly")?.unwrap_or(false);
        let hedge = flag("hedged")?.unwrap_or(false);
        let position = text("positionSide")?;
        let tif = text("timeInForce")?;
        let client = text("clientOrderId")?;
        if order.venue == Binance {
            if hedge
                || !matches!(position.as_deref(), None | Some("BOTH" | "LONG" | "SHORT"))
                || (matches!(position.as_deref(), Some("LONG" | "SHORT"))
                    && !matches!(p.at("reduceOnly"), Value::Null))
                || !matches!(p.at("positionIdx"), Value::Null)
                || !matches!(p.at("posSide"), Value::Null)
            {
                return Err(Reject::InvalidParams);
            }
        } else if (hedge && matches!(order.venue, Gate | Kucoin | Aster))
            || (reduce && order.venue == Mexc && !hedge)
        {
            // Aster forwards hedged and reduceOnly verbatim alongside
            // positionSide. Do not silently strip the caller's constraint.
            // The one-way MEXC adapter drops reduceOnly and rewrites side.
            // There is no independent close-only proof for that wire shape.
            return Err(Reject::Unsupported);
        }
        if order.venue != Binance {
            let long = (order.side == Side::Buy) != reduce;
            let expected = if long { "LONG" } else { "SHORT" };
            let idx = p.at("positionIdx");
            let leg = text("posSide")?;
            if position
                .as_deref()
                .is_some_and(|v| !hedge || v != expected || order.venue != Bingx)
                || leg
                    .as_deref()
                    .is_some_and(|v| !hedge || v != expected.to_lowercase() || order.venue != Okx)
                || (!matches!(idx, Value::Null)
                    && (!hedge
                        || order.venue != Bybit
                        || idx.as_i64() != Some(if long { 1 } else { 2 })))
            {
                return Err(Reject::InvalidParams);
            }
        }
        Ok(Self {
            pm,
            reduce,
            hedge,
            position,
            tif,
            client,
        })
    }
    fn verify(&self, order: &Order, f: &Fields) -> Result<(), Reject> {
        let get = |k: &str| f.0.get(k).map(String::as_str);
        let buy = order.side == Side::Buy;
        let side = if buy { "buy" } else { "sell" };
        let is_side =
            |expected: &str| get("side").is_some_and(|v| v.eq_ignore_ascii_case(expected));
        let yes = |k: &str| get(k) == Some("true");
        let valid = if order.venue == Binance {
            let kind = if order.price.is_some() {
                "LIMIT"
            } else {
                "MARKET"
            };
            let tif = match self.tif.as_deref() {
                Some("PO") => Some("GTX"),
                v => v,
            };
            get("side") == Some(if buy { "BUY" } else { "SELL" })
                && get("type") == Some(kind)
                && get("positionSide") == self.position.as_deref()
                && (if self.reduce {
                    yes("reduceOnly")
                } else {
                    matches!(get("reduceOnly"), None | Some("false"))
                })
                && !(matches!(self.position.as_deref(), Some("LONG" | "SHORT"))
                    && get("reduceOnly").is_some())
                && self
                    .client
                    .as_deref()
                    .is_none_or(|id| get("newClientOrderId") == Some(id))
                && tif.is_none_or(|t| get("timeInForce") == Some(t))
                && (order.price.is_some() || get("timeInForce").is_none())
                && [
                    "closePosition",
                    "stopPrice",
                    "priceMatch",
                    "activationPrice",
                ]
                .iter()
                .all(|k| get(k).is_none())
        } else if self.hedge {
            let long = buy != self.reduce;
            match order.venue {
                Bybit => is_side(side) && get("positionIdx") == Some(if long { "1" } else { "2" }),
                Okx => is_side(side) && get("posSide") == Some(if long { "long" } else { "short" }),
                Bingx => {
                    is_side(side)
                        && get("positionSide") == Some(if long { "LONG" } else { "SHORT" })
                        && get("reduceOnly").is_none()
                }
                Bitget => {
                    is_side(if long { "buy" } else { "sell" })
                        && get("tradeSide") == Some(if self.reduce { "Close" } else { "Open" })
                }
                Mexc => {
                    get("positionMode") == Some("1")
                        && get("side")
                            == Some(match (buy, self.reduce) {
                                // Use parseContractOrderSide: 2 buys to
                                // close a short and 4 sells to close a long.
                                (true, true) => "2",
                                (false, true) => "4",
                                (true, false) => "1",
                                (false, false) => "3",
                            })
                }
                _ => false,
            }
        } else if self.reduce {
            match order.venue {
                Gate => yes("reduce_only"),
                Bitget => is_side(side) && get("reduceOnly") == Some("YES"),
                Bybit | Okx | Kucoin | Bingx | Aster => is_side(side) && yes("reduceOnly"),
                _ => false,
            }
        } else {
            match order.venue {
                Gate => true, // size has already been checked with its sign
                Mexc => get("side") == Some(if buy { "1" } else { "3" }),
                _ => is_side(side),
            }
        };
        if valid {
            Ok(())
        } else {
            Err(Reject::WireMismatch)
        }
    }
}
impl Attempt {
    fn matches(&self, fields: &Fields) -> Result<(), Reject> {
        let order = &self.order;
        let (s, q, p) = order.venue.keys();
        if [
            "quantity",
            "qty",
            "sz",
            "size",
            "vol",
            "price",
            "px",
            "quoteOrderQty",
        ]
        .iter()
        .any(|&k| k != q && k != p && fields.0.contains_key(k))
        {
            return Err(Reject::WireMismatch);
        }
        match &order.price {
            Some(price) if fields.get(p)?.parse::<Decimal>().as_ref() != Ok(price) => {
                return Err(Reject::WireMismatch)
            }
            None if fields.0.contains_key(p) => return Err(Reject::WireMismatch),
            _ => {}
        }
        let raw = fields.get(q)?;
        let raw = if order.venue == Gate && order.side == Side::Sell {
            raw.strip_prefix('-').ok_or(Reject::WireMismatch)?
        } else {
            raw
        };
        let amount = raw.parse::<Decimal>().map_err(|_| Reject::WireMismatch)?;
        if fields.get(s)? != order.rules.id || amount != order.amount {
            return Err(Reject::WireMismatch);
        }
        self.instructions.verify(order, fields)
    }

    pub(super) fn check_params(&self, params: &Value) -> Result<(), Reject> {
        let text = serde_json::Value::from(params).to_string();
        let mut fields = Fields::default();
        fields.json(
            &text,
            self.order.venue == Okx && params.as_array().is_some(),
        )?;
        self.matches(&fields)
    }

    pub(super) fn check_wire(&self, url: &str, body: Option<&str>) -> Result<(), Reject> {
        let url = Url::parse(url).map_err(|_| Reject::UnexpectedRequest)?;
        if url.scheme() != "https"
            || !self.order.venue.endpoint(url.path())
            || url.fragment().is_some()
        {
            return Err(Reject::UnexpectedRequest);
        }
        if self.order.venue == Binance
            && self
                .instructions
                .pm
                .is_some_and(|pm| pm != (url.path() == "/papi/v1/um/order"))
        {
            return Err(Reject::UnexpectedRequest);
        }
        let mut fields = Fields::default();
        let query = url.query().unwrap_or_default();
        let body = body.unwrap_or_default();
        if matches!(self.order.venue, Binance | Aster | Bingx) {
            // A duplicate in the query and body is ambiguous even when the two
            // values currently agree. Signers may select different occurrences.
            fields.form(query)?;
            fields.form(body)?;
        } else {
            if !query.is_empty() {
                return Err(Reject::UnexpectedRequest);
            }
            fields.json(body, url.path() == "/api/v5/trade/batch-orders")?;
        }
        self.matches(&fields)
    }
}
