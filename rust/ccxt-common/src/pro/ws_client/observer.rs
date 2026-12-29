//! Opt-in transport evidence for a single private watch. No URL, credentials,
//! raw response or account fields are included in the events.
use super::{now_ms, ClientState, SocketScope};
use crate::Value;
use std::sync::Arc;
use tokio::sync::broadcast;

/// The caller recognizes only the acknowledgement of the subscribed channel.
/// Authentication, an outbound subscription and an initial REST result do not
/// confirm a stream. The classifier must not retain the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Incoming {
    Subscribed,
    Heartbeat,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketChange {
    Opened,
    Received(Incoming),
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketEvent {
    pub generation: i64,
    pub at_ms: i64,
    pub change: SocketChange,
}

type Classifier = dyn Fn(&Value) -> Option<Incoming> + Send + Sync;

#[derive(Clone)]
pub struct SocketObserver {
    scope: SocketScope,
    classify: Arc<Classifier>,
    tx: broadcast::Sender<SocketEvent>,
}

tokio::task_local! { static OBSERVER: SocketObserver; }

impl SocketObserver {
    /// Create once per exchange instance before starting the first watch.
    /// Lag or a generation change invalidates the consumer's previous snapshot.
    pub fn new(
        scope: SocketScope,
        classify: impl Fn(&Value) -> Option<Incoming> + Send + Sync + 'static,
    ) -> (Self, broadcast::Receiver<SocketEvent>) {
        let (tx, rx) = broadcast::channel(64);
        (
            Self {
                scope,
                classify: Arc::new(classify),
                tx,
            },
            rx,
        )
    }

    pub async fn run<F: std::future::Future>(&self, watch: F) -> F::Output {
        self.scope.run(OBSERVER.scope(self.clone(), watch)).await
    }
}

pub(super) struct Connection {
    generation: i64,
    observer: SocketObserver,
}

impl Connection {
    pub(super) fn begin(client: &ClientState) -> Option<Self> {
        let observer = OBSERVER.try_with(Clone::clone).ok()?;
        if client.scope != observer.scope || client.scope == SocketScope::default() {
            return None;
        }
        let c = Self {
            generation: client.generation,
            observer,
        };
        c.emit(SocketChange::Opened);
        Some(c)
    }

    pub(super) fn heartbeat(&self) {
        self.emit(SocketChange::Received(Incoming::Heartbeat));
    }

    pub(super) fn receive(&self, msg: &Value) {
        if let Some(signal) = (self.observer.classify)(msg) {
            self.emit(SocketChange::Received(signal));
        }
    }

    fn emit(&self, change: SocketChange) {
        let _ = self.observer.tx.send(SocketEvent {
            generation: self.generation,
            at_ms: now_ms(),
            change,
        });
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.emit(SocketChange::Closed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pro::ws_client::{drop_client, ensure_client, PositionSockets};
    use futures::{SinkExt, StreamExt};
    use tokio::{
        net::TcpListener,
        time::{timeout, Duration},
    };
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    #[tokio::test]
    async fn scoped_ack_heartbeat_and_disconnect_use_the_real_socket_generation() {
        timeout(Duration::from_secs(8), exercise()).await.unwrap();
    }

    async fn exercise() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let owner = PositionSockets::default();
        let other = PositionSockets::default();
        let recognize = |v: &Value| match v.at("channel").as_str() {
            Some("positions") if v.at("event").as_str() == Some("subscribe") => {
                Some(Incoming::Subscribed)
            }
            Some("denied") => Some(Incoming::Rejected),
            _ => None,
        };
        let (observer, mut events) = SocketObserver::new(owner.scope(), recognize);
        let (second, mut unrelated) = SocketObserver::new(other.scope(), recognize);
        let connect = |watch: SocketObserver| {
            let url = url.clone();
            let listener = &listener;
            async move {
                let (state, stream) =
                    tokio::join!(watch.run(ensure_client(&url, None, false)), async {
                        accept_async(listener.accept().await.unwrap().0)
                            .await
                            .unwrap()
                    });
                (state.unwrap(), stream)
            }
        };
        let (a, mut peer) = connect(observer.clone()).await;
        let (_b, mut idle) = connect(second).await;
        let opened = events.recv().await.unwrap();
        assert_eq!(opened.change, SocketChange::Opened);
        assert_ne!(
            unrelated.recv().await.unwrap().generation,
            opened.generation
        );
        assert!(opened.at_ms > 0);
        peer.send(Message::Text(r#"{"event":"login","success":true}"#.into()))
            .await
            .unwrap();
        a.next_message().await.unwrap();
        assert!(events.try_recv().is_err());
        peer.send(Message::Text(
            r#"{"event":"subscribe","channel":"positions"}"#.into(),
        ))
        .await
        .unwrap();
        let ack = events.recv().await.unwrap();
        assert_eq!(ack.change, SocketChange::Received(Incoming::Subscribed));
        assert_eq!(ack.generation, opened.generation);
        // No call to next_message is needed to deliver a real transport pong.
        peer.send(Message::Pong(vec![])).await.unwrap();
        let beat = events.recv().await.unwrap();
        assert_eq!(beat.change, SocketChange::Received(Incoming::Heartbeat));
        assert_eq!(beat.generation, opened.generation);
        assert!(unrelated.try_recv().is_err());
        peer.close(None).await.unwrap();
        let closed = events.recv().await.unwrap();
        assert_eq!(closed.change, SocketChange::Closed);
        assert_eq!(closed.generation, opened.generation);
        let (_new, _peer) = connect(observer).await;
        let replacement = events.recv().await.unwrap();
        assert_ne!(replacement.generation, opened.generation);
        assert_eq!(replacement.change, SocketChange::Opened);
        assert!(unrelated.try_recv().is_err());
        idle.send(Message::Text(r#"{"channel":"denied"}"#.into()))
            .await
            .unwrap();
        assert_eq!(
            unrelated.recv().await.unwrap().change,
            SocketChange::Received(Incoming::Rejected)
        );
        owner.scope().with(|| drop_client(&url));
        other.scope().with(|| drop_client(&url));
        assert!(idle.next().await.is_some());
    }
}
