//! The PM strategy's only market operation is an emergency BUY to reduce a
//! short. There is deliberately no generic market-order constructor.
use super::{
    wire::Venue, Decimal, ExchangeBase, MarketRules, Order, Reject, Side, SubmitError, Unit, Value,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShortMode {
    OneWay,
    Hedge,
}

#[derive(Debug)]
pub struct ShortReduction {
    order: Order,
    mode: ShortMode,
}

impl MarketRules {
    fn pm_source(&self) -> Result<&super::catalog::Source, Reject> {
        self.source
            .as_ref()
            .filter(|s| {
                s.venue == Venue::Binance
                    && self.symbol.ends_with("/USDT:USDT")
                    && self.active == Some(true)
                    && self.contract_size.one()
            })
            .ok_or(Reject::Unsupported)
    }

    pub fn market_amount_step(&self) -> Option<&Decimal> {
        Some(&self.source.as_ref()?.market.as_ref()?.step)
    }
    pub fn market_amount_limits(&self) -> Option<&super::Range> {
        Some(&self.source.as_ref()?.market.as_ref()?.range)
    }

    /// The caller owns position size, freshness and authorization. A reference
    /// price is only for notional validation, never an execution price or a
    /// field in the signed request. Supply the applicable trusted mark, not a
    /// quote cached before a disconnect. Never infer a missing price.
    pub fn reduce_short_market(
        &self,
        quantity: &str,
        mode: ShortMode,
        reference_price: Option<&str>,
    ) -> Result<ShortReduction, Reject> {
        let lot = self
            .pm_source()?
            .market
            .as_ref()
            .ok_or(Reject::Unsupported)?;
        let amount: Decimal = quantity.parse()?;
        if amount.zero() {
            return Err(Reject::InvalidDecimal);
        }
        amount.units(&lot.step)?;
        lot.range.check(&amount)?;
        let min = lot.check_min && mode == ShortMode::Hedge;
        let max = lot.check_max;
        if min || max {
            let price: Decimal = reference_price.ok_or(Reject::ReferenceRequired)?.parse()?;
            if price.zero() {
                return Err(Reject::InvalidDecimal);
            }
            let notional = amount.times(&price);
            let cost = &self.limits.cost;
            if (min && cost.min.as_ref().is_some_and(|v| &notional < v))
                || (max && cost.max.as_ref().is_some_and(|v| &notional > v))
            {
                return Err(Reject::OutsideLimits);
            }
        }
        Ok(ShortReduction {
            mode,
            order: Order {
                venue: Venue::Binance,
                rules: self.clone(),
                side: Side::Buy,
                amount,
                price: None,
            },
        })
    }

    /// Limit variant for the existing PM maker strategy. Only an enforced
    /// one-way reduceOnly instruction can skip the minimum notional.
    pub fn reduce_short_limit(
        &self,
        quantity: &str,
        mode: ShortMode,
        price: &str,
    ) -> Result<ShortReduction, Reject> {
        self.pm_source()?;
        let order = self.checked_limit(
            "binance",
            Side::Buy,
            quantity,
            Unit::Base,
            price,
            mode == ShortMode::OneWay,
        )?;
        Ok(ShortReduction {
            mode,
            order: order.into_order(),
        })
    }
}
impl ShortReduction {
    pub fn amount(&self) -> &Decimal {
        &self.order.amount
    }

    pub async fn submit<T: ExchangeBase>(
        self,
        ex: &mut T,
        client_order_id: &str,
    ) -> Result<Value, SubmitError> {
        if client_order_id.is_empty()
            || client_order_id.len() > 36
            || !client_order_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-_:/".contains(&c))
        {
            return Err(SubmitError::NotSent(Reject::InvalidParams));
        }
        let mut params =
            serde_json::json!({"portfolioMargin":true,"clientOrderId":client_order_id});
        match self.mode {
            ShortMode::OneWay => params["reduceOnly"] = true.into(),
            ShortMode::Hedge => params["positionSide"] = "SHORT".into(),
        }
        if self.order.price.is_some() {
            params["timeInForce"] = "GTX".into();
        }
        self.order.submit(ex, params.into()).await
    }
}
