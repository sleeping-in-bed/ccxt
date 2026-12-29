//! Loopback tests of the typed watch call and the actual tungstenite transport.
//! Keep the exchange URLs and markets local, even if a subscription fails.
#![cfg(all(feature = "mexc", feature = "bitget"))]

use ccxt_pro::{
    pro::ws_client::{drop_client, get_client},
    serde_json::{json, Value as Json},
    types::Ticker,
    Bitget, Mexc, Value,
};
use futures::{SinkExt, StreamExt};
use std::future::Future;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::{advance, pause};
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

const SYMBOL: &str = "BTC/USDT:USDT";
type Peer = WebSocketStream<TcpStream>;
type Watch = JoinHandle<(Venue, ccxt_pro::Result<Ticker>)>;

enum Venue {
    Mexc(Box<Mexc>),
    Bitget(Box<Bitget>),
}

impl Venue {
    fn watch(mut self) -> Watch {
        tokio::spawn(async move {
            let result = match &mut self {
                Self::Mexc(e) => e.watch_ticker(SYMBOL, ()).await,
                Self::Bitget(e) => e.watch_ticker(SYMBOL, ()).await,
            };
            (self, result)
        })
    }
}

#[derive(Debug, Clone, Copy)]
enum Feed {
    Mexc,
    Bitget,
}

impl Feed {
    fn venue(self, url: &str) -> Venue {
        let market_id = match self {
            Self::Mexc => "BTC_USDT",
            Self::Bitget => "BTCUSDT",
        };
        let config = Value::from(json!({
            "urls": {"api": {"ws": {"swap": url, "public": url}}},
            "markets": [{
                "symbol": SYMBOL, "id": market_id, "type": "swap", "swap": true, "spot": false,
                "contract": true, "linear": true, "base": "BTC", "quote": "USDT",
                "settle": "USDT", "settleId": "USDT"
            }]
        }));
        let venue = match self {
            Self::Mexc => Venue::Mexc(Box::new(Mexc::new(config))),
            Self::Bitget => Venue::Bitget(Box::new(Bitget::new(config))),
        };
        let (client, endpoint): (&ccxt_pro::Exchange, _) = match &venue {
            Venue::Mexc(e) => (e, "swap"),
            Venue::Bitget(e) => (e, "public"),
        };
        assert!(client.markets.as_ref().unwrap().contains_key(SYMBOL));
        assert_eq!(client.urls["api"].at("ws").at(endpoint).as_str(), Some(url));
        venue
    }

    fn period(self) -> Duration {
        Duration::from_secs(match self {
            Self::Mexc => 8,
            Self::Bitget => 30,
        })
    }

    fn ping(self) -> Message {
        Message::Text(
            match self {
                Self::Mexc => r#"{"method":"ping"}"#,
                Self::Bitget => "ping",
            }
            .into(),
        )
    }

    fn pong(self) -> Message {
        Message::Text(
            match self {
                Self::Mexc => r#"{"channel":"pong","data":123}"#,
                Self::Bitget => "pong",
            }
            .into(),
        )
    }

    fn ticker(self) -> Message {
        Message::Text(
            match self {
                Self::Mexc => json!({"channel":"push.ticker","symbol":"BTC_USDT",
                "data":{"symbol":"BTC_USDT","lastPrice":123,"timestamp":1700000000000i64}}),
                Self::Bitget => json!({"action":"snapshot","arg":{"instType":"USDT-FUTURES",
                "channel":"ticker","instId":"BTCUSDT"},"data":[{"instId":"BTCUSDT",
                "lastPr":"123","ts":"1700000000000"}]}),
            }
            .to_string(),
        )
    }
}

// While waiting on real TCP, keep Tokio from jumping to its next timer.
// Only advance() below should move the paused clock.
async fn io<T>(operation: impl Future<Output = T>) -> T {
    let start = Instant::now();
    tokio::select! {
        result = operation => result,
        _ = async {
            while start.elapsed() < Duration::from_secs(3) {
                tokio::task::yield_now().await;
            }
        } => panic!("timed out waiting for loopback I/O"),
    }
}

async fn frame(peer: &mut Peer) -> Message {
    io(peer.next()).await.expect("socket closed").unwrap()
}

async fn connect(listener: &TcpListener, venue: Venue, feed: Feed) -> (Watch, Peer) {
    let watch = venue.watch();
    let (tcp, _) = io(listener.accept()).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let mut peer = io(accept_async(tcp)).await.unwrap();
    let sub: Json =
        ccxt_pro::serde_json::from_str(frame(&mut peer).await.to_text().unwrap()).unwrap();
    match feed {
        Feed::Mexc => assert_eq!(sub["method"], "sub.ticker"),
        Feed::Bitget => assert_eq!(sub["op"], "subscribe"),
    }
    // Tokio rounds timer deadlines up to its next millisecond.
    advance(Duration::from_millis(2)).await;
    barrier(&mut peer).await;
    (watch, peer)
}

// A control ping following a text reply provides a TCP ordering barrier.
// The transport's automatic control pong must never substitute for a venue reply.
async fn barrier(peer: &mut Peer) {
    peer.send(Message::Ping(vec![42])).await.unwrap();
    assert_eq!(frame(peer).await, Message::Pong(vec![42]));
}

async fn heartbeats(feed: Feed, peer: &mut Peer, n: u32) {
    for _ in 0..n {
        advance(feed.period() - Duration::from_secs(1)).await;
        barrier(peer).await; // no early ping, even after replacing the connection
        advance(Duration::from_secs(1)).await;
        assert_eq!(frame(peer).await, feed.ping(), "{feed:?}");
        peer.send(feed.pong()).await.unwrap();
        barrier(peer).await;
    }
}

async fn exercise(feed: Feed) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    pause();
    let (watch, mut peer) = connect(&listener, feed.venue(&url), feed).await;
    let ticks = 360 / feed.period().as_secs() as u32;
    heartbeats(feed, &mut peer, ticks).await;
    assert!(!watch.is_finished(), "pong must not resolve watch_ticker");
    peer.send(feed.ticker()).await.unwrap();
    let (venue, result) = io(watch).await.unwrap();
    let ticker = result.unwrap();
    assert_eq!(ticker.symbol, SYMBOL);
    assert_eq!(ticker.last, Some(123.0));

    // No pending watch call during this gap. Reader and keepalive stay alive.
    heartbeats(feed, &mut peer, 4).await;
    let watch = venue.watch();
    barrier(&mut peer).await;
    for _ in 0..2 {
        advance(feed.period()).await;
        assert_eq!(frame(&mut peer).await, feed.ping());
        peer.send(Message::Pong(vec![])).await.unwrap();
        let other = match feed {
            Feed::Mexc => Feed::Bitget,
            Feed::Bitget => Feed::Mexc,
        };
        peer.send(other.pong()).await.unwrap();
        barrier(&mut peer).await;
    }
    advance(feed.period()).await;
    let (venue, result) = io(watch).await.unwrap();
    let err = result.unwrap_err();
    assert!(err.is("RequestTimeout"), "{err}");
    assert!(err.message.contains("ping-pong"), "{err}");
    assert!(get_client(&url).is_none());
    assert!(matches!(
        io(peer.next()).await,
        Some(Ok(Message::Close(_))) | None
    ));

    // Same URL, new subscription. A second timer would interleave extra pings.
    let (watch, mut next) = connect(&listener, venue, feed).await;
    heartbeats(feed, &mut next, 5).await;
    next.close(None).await.unwrap();
    let (venue, result) = io(watch).await.unwrap();
    assert_eq!(result.unwrap_err().kind, "NetworkError");
    let (watch, mut last) = connect(&listener, venue, feed).await;
    heartbeats(feed, &mut last, 4).await;
    last.send(feed.ticker()).await.unwrap();
    assert_eq!(io(watch).await.unwrap().1.unwrap().last, Some(123.0));
    drop_client(&url);
    assert!(matches!(
        io(last.next()).await,
        Some(Ok(Message::Close(_))) | None
    ));
    println!(
        "{feed:?}: {ticks} heartbeats over 360s, silent consumer, timeout and reconnect verified"
    );
}

#[tokio::test]
async fn mexc_json_heartbeat() {
    exercise(Feed::Mexc).await;
}

#[tokio::test]
async fn bitget_text_heartbeat() {
    exercise(Feed::Bitget).await;
}

#[tokio::test]
async fn original_waiter_cannot_take_replacement_message() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    pause();
    let feed = Feed::Bitget;
    let (watch, mut peer) = connect(&listener, feed.venue(&url), feed).await;
    let old = get_client(&url).unwrap();
    drop_client(&url);
    let (replacement, mut peer2) = connect(&listener, feed.venue(&url), feed).await;
    let (_, res) = io(watch).await.unwrap();
    assert!(res.unwrap_err().is("NetworkError"));
    assert!(matches!(
        io(peer.next()).await,
        Some(Ok(Message::Close(_))) | None
    ));
    let new = get_client(&url).unwrap();
    assert!(!std::sync::Arc::ptr_eq(&new, &old));
    heartbeats(feed, &mut peer2, 5).await;
    peer2.send(feed.ticker()).await.unwrap();
    assert_eq!(io(replacement).await.unwrap().1.unwrap().last, Some(123.0));
    // The closed handle must not drain a frame queued for the new socket.
    peer2
        .send(Message::Text("new-socket".into()))
        .await
        .unwrap();
    barrier(&mut peer2).await;
    assert_eq!(io(old.next_message()).await, None);
    assert_eq!(
        io(new.next_message()).await,
        Some(Value::from("new-socket"))
    );
    drop_client(&url);
}

#[tokio::test]
async fn unchanged_control_ping() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    pause();
    let (client, mut peer) = io(async {
        tokio::join!(
            ccxt_pro::pro::ws_client::ensure_client(&url, None, true),
            async {
                accept_async(listener.accept().await.unwrap().0)
                    .await
                    .unwrap()
            }
        )
    })
    .await;
    assert!(client.unwrap().send_text("subscription".to_string()));
    assert_eq!(frame(&mut peer).await, Message::Text("subscription".into()));
    advance(Duration::from_millis(2)).await;
    barrier(&mut peer).await;
    for _ in 0..4 {
        advance(Duration::from_secs(30)).await;
        assert_eq!(frame(&mut peer).await, Message::Ping(vec![]));
        barrier(&mut peer).await;
    }
    drop_client(&url);
}
