//! Capture only public instrument responses during a real, forced load. Raw
//! numbers never make a round trip through the adapter's float-based Market.
use super::{native, wire::Venue, ExchangeBase, ExchangeError, MarketRules, Reject, Value};
use crate::exchange::ExchangeRuntime;
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{Arc, Weak},
    time::{SystemTime, UNIX_EPOCH},
};

/// Receipt of this particular page, not the completion of the whole refresh.
/// Only explicit exchange response timestamps are exposed as exchange time.
#[derive(Clone, Copy, Debug)]
pub struct MarketTime {
    pub received_at_ms: i64,
    pub exchange_time_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub(super) struct Source {
    pub venue: Venue,
    pub time: MarketTime,
    pub market: Option<native::MarketLot>,
    directory: Weak<crate::value::HashMap<String, Value>>,
}

impl Source {
    pub fn check<T: ExchangeBase>(&self, ex: &T) -> Result<(), Reject> {
        // set_markets_from_exchange shares this allocation. A replacement or
        // copy-on-write change invalidates the intent even for equal floats.
        let current = ex.markets.as_ref().ok_or(Reject::MarketChanged)?;
        if !self.directory.ptr_eq(&Arc::downgrade(current)) {
            return Err(Reject::MarketChanged);
        }
        Ok(())
    }
}

struct Capture {
    venue: Venue,
    rows: HashMap<String, Result<native::Instrument, Reject>>,
}
tokio::task_local! { static CAPTURE: RefCell<Capture>; }

pub(in crate::exchange) fn observe(method: &str, url: &str, body: &str) {
    if method != "GET" {
        return;
    }
    let _ = CAPTURE.try_with(|cell| {
        let mut capture = cell.borrow_mut();
        let venue = capture.venue;
        if !native::instruments(venue, url) {
            return;
        }
        let Ok(ms) = SystemTime::now().duration_since(UNIX_EPOCH) else {
            return;
        };
        native::collect(venue, body, ms.as_millis() as i64, &mut capture.rows);
    });
}

// A structured mock has already lost the numeric tokens and cannot attest to
// precise rules. Raw mock responses use the production decoder and collector.
pub(in crate::exchange) fn mock(method: &str, url: &str, value: Value) -> crate::Result<Value> {
    if let Value::Str(text) = &value {
        if CAPTURE.try_with(|_| ()).is_ok() {
            observe(method, url, text);
            return crate::json_decoder::decode(text)
                .map_err(|_| ExchangeError::new("BadResponse", "invalid instrument JSON"));
        }
    }
    Ok(value)
}

/// Immutable rules for one market generation. Refresh on a staging exchange,
/// then publish this catalog together with its shared market directory.
#[derive(Debug)]
pub struct MarketCatalog {
    rules: HashMap<String, Result<MarketRules, Reject>>,
}
impl MarketCatalog {
    pub async fn load<T: ExchangeBase>(ex: &mut T) -> crate::Result<Self> {
        let venue = Venue::parse(ex.id.as_str().unwrap_or_default())
            .map_err(|_| ExchangeError::new("NotSupported", "unsupported exact market source"))?;
        let scope = RefCell::new(Capture {
            venue,
            rows: HashMap::new(),
        });
        let mut rows = CAPTURE
            .scope(scope, async {
                ex.load_markets(true, ()).await?;
                Ok::<_, ExchangeError>(CAPTURE.with(|c| std::mem::take(&mut c.borrow_mut().rows)))
            })
            .await?;
        let markets = ex
            .markets
            .as_ref()
            .ok_or_else(|| ExchangeError::new("BadResponse", "missing market directory"))?;
        let mut rules = HashMap::new();
        for (symbol, raw) in markets.iter() {
            if raw.at("swap").as_bool() != Some(true) || raw.at("linear").as_bool() != Some(true) {
                continue;
            }
            let Some(id) = raw.at("id").as_str() else {
                continue;
            };
            let result = rows
                .remove(id)
                .unwrap_or(Err(Reject::PrecisionLoss))
                .and_then(|r| {
                    let rule = MarketRules {
                        symbol: symbol.clone(),
                        id: id.to_owned(),
                        swap: true,
                        linear: true,
                        inverse: false,
                        active: raw.at("active").as_bool(),
                        contract_size: r.size,
                        precision: r.precision,
                        limits: r.limits,
                        source: Some(Source {
                            time: r.time,
                            venue,
                            directory: Arc::downgrade(markets),
                            market: r.market,
                        }),
                    };
                    rule.check_raw(raw)?;
                    Ok(rule)
                });
            rules.insert(symbol.clone(), result);
        }
        Ok(Self { rules })
    }

    /// Missing, ambiguous or unprovable instruments are unavailable individually.
    pub fn rules(&self, symbol: &str) -> Result<&MarketRules, Reject> {
        self.rules
            .get(symbol)
            .ok_or(Reject::InvalidMarket)?
            .as_ref()
            .map_err(|r| *r)
    }
}
