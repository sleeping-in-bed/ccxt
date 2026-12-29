//! Optional per-call admission for REST, implicit reads and private socket traffic.
//! The host receives only enums, numbers and a deadline it already owns. In
//! particular the observer never sees URL segments, order data or auth headers.
use super::ExchangeError;
use futures::future::BoxFuture;
use std::{cell::RefCell, future::Future, sync::Arc};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Group {
    Spot,
    Linear,
    Inverse,
    Portfolio,
    Assets,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    Http {
        group: Group,
        weight: u32,
        read: bool,
    },
    Upgrade,
    Frame,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Shared,
    Account,
    Product,
}

#[derive(Clone, Copy, Debug)]
pub struct Feedback {
    pub status: u16,
    pub scope: Scope,
    pub retry_seconds: Option<u64>,
    pub weight_1m: Option<u32>,
    pub orders_1m: Option<u32>,
    pub orders_10s: Option<u32>,
}

#[derive(Debug)]
pub struct Denied;

pub trait Governor: Send + Sync {
    fn reserve(&self, request: Request) -> BoxFuture<'_, Result<Box<dyn Permit>, Denied>>;
}

/// Drop returns unspent quota. dispatch must not wait or sign a request.
pub trait Permit: Send + Sync {
    fn dispatch(&mut self, read: bool) -> Result<(), Denied>;
    fn observe(&self, response: Feedback);
}

type Ticket = Box<dyn Permit>;
struct Context {
    governor: Arc<dyn Governor>,
    pending: RefCell<Option<Ticket>>,
}

tokio::task_local! { static CONTEXT: Context; }

pub async fn run<F: Future>(governor: Arc<dyn Governor>, work: F) -> F::Output {
    CONTEXT
        .scope(
            Context {
                governor,
                pending: RefCell::default(),
            },
            work,
        )
        .await
}

pub(crate) fn current() -> Option<Arc<dyn Governor>> {
    CONTEXT.try_with(|c| c.governor.clone()).ok()
}

pub(super) fn denied(_: Denied) -> ExchangeError {
    ExchangeError::new("QuotaDenied", "transport not dispatched")
}

fn units(cost: f64) -> u32 {
    if cost.is_finite() {
        (cost.ceil() as u32).max(1)
    } else {
        1
    }
}

fn read(verb: &str) -> bool {
    verb.eq_ignore_ascii_case("GET") || verb.eq_ignore_ascii_case("HEAD")
}

pub(super) async fn before_sign(
    scope: &str,
    verb: &str,
    cost: f64,
) -> crate::Result<Option<Ticket>> {
    let Some(gov) = current() else {
        return Ok(None);
    };
    let group = match scope {
        "public" | "private" => Group::Spot,
        "fapiPublic" | "fapiPrivate" | "fapiPublicV2" | "fapiPrivateV2" | "fapiPrivateV3" => {
            Group::Linear
        }
        "dapiPublic" | "dapiPrivate" => Group::Inverse,
        "papi" | "papiV2" => Group::Portfolio,
        "sapi" | "sapiV2" | "sapiV3" | "sapiV4" => Group::Assets,
        _ => Group::Other,
    };
    gov.reserve(Request::Http {
        group,
        weight: units(cost),
        read: read(verb),
    })
    .await
    .map(Some)
    .map_err(denied)
}

// The generated fetch2 calls throttle immediately before signing. Replace
// its sleep, keeping the ticket local to this invocation until fetch.
pub(super) async fn prepare(cost: f64) -> bool {
    if current().is_none() {
        return false;
    }
    let pending = before_sign("", "", cost)
        .await
        .unwrap_or_else(|_| panic!("[QuotaDenied] request stopped before signing"));
    CONTEXT.with(|c| c.pending.replace(pending));
    true
}

pub(super) async fn transport(verb: &str, ticket: Option<Ticket>) -> crate::Result<Option<Ticket>> {
    let pending = ticket.or_else(|| CONTEXT.try_with(|c| c.pending.take()).ok().flatten());
    if pending.is_some() {
        Ok(pending)
    } else {
        before_sign("", verb, 1.0).await
    }
}

pub(super) fn dispatch(ticket: &mut Option<Ticket>, verb: &str) -> crate::Result<()> {
    if let Some(ticket) = ticket {
        ticket.dispatch(read(verb)).map_err(denied)?;
    }
    Ok(())
}

pub(crate) fn observe(ticket: &Option<Ticket>, status: u16, headers: &reqwest::header::HeaderMap) {
    let Some(ticket) = ticket else {
        return;
    };
    let text = |name: &str| headers.get(name)?.to_str().ok();
    let count = |name: &str| text(name)?.parse::<u32>().ok();
    let retry_seconds = text("retry-after")
        .and_then(|value| {
            value.parse::<u64>().ok().or_else(|| {
                let at = chrono::DateTime::parse_from_rfc2822(value)
                    .ok()?
                    .timestamp_millis();
                let left = at
                    .saturating_sub(chrono::Utc::now().timestamp_millis())
                    .max(0) as u64;
                Some(left.div_ceil(1000))
            })
        })
        .map(|seconds| seconds.max(1));
    let scope = match text("x-ratelimit-scope") {
        Some("account" | "uid" | "user") => Scope::Account,
        Some("resource" | "product" | "endpoint") => Scope::Product,
        _ => Scope::Shared,
    };
    ticket.observe(Feedback {
        status,
        scope,
        retry_seconds,
        weight_1m: count("x-mbx-used-weight-1m"),
        orders_1m: count("x-mbx-order-count-1m"),
        orders_10s: count("x-mbx-order-count-10s"),
    });
}

pub(crate) async fn socket(
    gov: Option<&Arc<dyn Governor>>,
    request: Request,
) -> Result<Option<Ticket>, String> {
    let Some(gov) = gov else {
        return Ok(None);
    };
    let denied = |_| "[QuotaDenied] socket admission denied".to_string();
    let mut ticket = gov.reserve(request).await.map_err(denied)?;
    ticket.dispatch(false).map_err(denied)?;
    Ok(Some(ticket))
}
