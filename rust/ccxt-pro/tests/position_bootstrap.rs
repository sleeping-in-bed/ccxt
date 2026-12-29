//! Cancellation and reconnection at the Rust Pro drive-loop boundary.
use ccxt_pro::{
    exchange::DerivedExchange, pro::ws_client, Exchange, ExchangeBase, ExchangeRuntime, Value,
};
use std::{future::Future, pin::Pin};
use tokio::time::{timeout, Duration};

const URL: &str = "wss://offline.invalid/positions";
const HASH: &str = "fetchPositionsSnapshot";

struct PendingRest {
    inner: Exchange,
    calls: usize,
}
impl std::ops::Deref for PendingRest {
    type Target = Exchange;
    fn deref(&self) -> &Exchange {
        &self.inner
    }
}
impl std::ops::DerefMut for PendingRest {
    fn deref_mut(&mut self) -> &mut Exchange {
        &mut self.inner
    }
}
impl DerivedExchange for PendingRest {}
impl ExchangeBase for PendingRest {
    fn call_dynamic<'a>(
        &'a mut self,
        method: &'a str,
        args: &'a [Value],
    ) -> Pin<Box<dyn Future<Output = Value> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!(method, "load_positions_snapshot");
            self.calls += 1;
            if self.calls == 1 {
                std::future::pending::<()>().await;
            }
            let client = ws_client::ClientHandle::from_value(&args[0]);
            client.get_future(HASH).resolve(Value::Array(vec![]), None);
            Value::Null
        })
    }
}

#[tokio::test]
async fn cancelled_rest_does_not_strand_the_next_watch() {
    let mut ex = PendingRest {
        inner: Exchange::new(None),
        calls: 0,
    };
    let scope = ex.internals.position_sockets.scope();
    scope
        .run(async {
            ws_client::mock_setup(URL);
            let handle = ws_client::ClientHandle::from_value(&ws_client::client_value(URL));
            handle.future(HASH);
            handle.queue_position_snapshot(HASH.to_owned(), vec![]);
            let wait = ex.watch(URL, HASH, Value::Null, HASH, Value::Null);
            assert!(timeout(Duration::from_millis(30), wait).await.is_err());
            assert_eq!(ex.calls, 1);
            assert!(ex.internals.dispatch_stack.is_empty());
            let retry = ex.watch(URL, HASH, Value::Null, HASH, Value::Null);
            assert_eq!(
                timeout(Duration::from_secs(1), retry).await.unwrap(),
                Value::Array(vec![])
            );
            assert_eq!(ex.calls, 2);
        })
        .await;
}

#[tokio::test]
async fn unrelated_venue_can_still_watch_a_matching_hash() {
    let mut ex = PendingRest {
        inner: Exchange::new(None),
        calls: 0,
    };
    ws_client::mock_setup(URL);
    let name = "swap:fetchPositionsSnapshot";
    ws_client::get_client(URL)
        .unwrap()
        .resolve(name, Value::Int(7));
    assert_eq!(
        ex.watch(URL, name, Value::Null, name, Value::Null).await,
        Value::Int(7)
    );
    assert_eq!(ex.calls, 0);
    ws_client::drop_client(URL);
}
