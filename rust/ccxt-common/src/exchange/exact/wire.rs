//! Check the actual order shape, including the exact number tokens of a
//! signed JSON body. No substring matching or float re-serialization here.
use super::{Decimal, LimitOrder, Reject, Side, Unit};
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

impl LimitOrder {
    fn matches(&self, fields: &Fields) -> Result<(), Reject> {
        let (s, q, p) = self.venue.keys();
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
        let price = fields
            .get(p)?
            .parse::<Decimal>()
            .map_err(|_| Reject::WireMismatch)?;
        let raw = fields.get(q)?;
        let raw = if self.venue == Gate && self.side == Side::Sell {
            raw.strip_prefix('-').ok_or(Reject::WireMismatch)?
        } else {
            raw
        };
        let amount = raw.parse::<Decimal>().map_err(|_| Reject::WireMismatch)?;
        if fields.get(s)? != self.rules.id || amount != self.amount || price != self.price {
            return Err(Reject::WireMismatch);
        }
        Ok(())
    }

    pub(super) fn check_params(&self, params: &Value) -> Result<(), Reject> {
        let text = serde_json::Value::from(params).to_string();
        let mut fields = Fields::default();
        fields.json(&text, self.venue == Okx && params.as_array().is_some())?;
        self.matches(&fields)
    }

    pub(super) fn check_wire(&self, url: &str, body: Option<&str>) -> Result<(), Reject> {
        let url = Url::parse(url).map_err(|_| Reject::UnexpectedRequest)?;
        if url.scheme() != "https" || !self.venue.endpoint(url.path()) || url.fragment().is_some() {
            return Err(Reject::UnexpectedRequest);
        }
        let mut fields = Fields::default();
        let query = url.query().unwrap_or_default();
        let body = body.unwrap_or_default();
        if matches!(self.venue, Binance | Aster | Bingx) {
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
