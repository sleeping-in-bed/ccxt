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

// MEXC contract JSON frames. Exercise the same dynamic dispatch as the gateway,
// including conversion to typed results and back to a Value before stripping info.
mod mexc_contract {
    use super::*;
    use ccxt_pro::{runtime::call_typed, ExchangeBase};

    const TS: i64 = 1_781_768_636_372;
    const FIRST: i64 = 17_517_861_972;
    const SECOND: i64 = 17_517_861_973;
    const ORDER: i64 = 265_307_163_526_610_432;

    async fn fixture() -> (TcpListener, String, Mexc) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let ex = Mexc::new(Value::from(json!({
            "apiKey":"loopback", "secret":"mock-only",
            "urls":{"api":{"ws":{"swap":url,"spot":url}}},
            "options":{"defaultType":"swap"},
            "markets":[
                {"symbol":SYMBOL,"id":"BTC_USDT","base":"BTC","quote":"USDT","settle":"USDT",
                 "type":"swap","swap":true,"contract":true,"linear":true,"contractSize":0.0001},
                {"symbol":"ETH/USDT:USDT","id":"ETH_USDT","base":"ETH","quote":"USDT","settle":"USDT",
                 "type":"swap","swap":true,"contract":true,"linear":true,"contractSize":0.01}
            ]
        })));
        assert_eq!(
            ex.urls["api"].at("ws").at("swap").as_str(),
            Some(url.as_str())
        );
        assert!(ex.markets.as_ref().unwrap().contains_key(SYMBOL));
        (listener, url, ex)
    }

    async fn watch(ex: &mut Mexc, method: &str, scope: Json) -> ccxt_pro::Result<Json> {
        let args = [
            Value::from(scope),
            Value::Null,
            Value::Null,
            Value::from(json!({})),
        ];
        let reply = io(call_typed(ex.call_dynamic(method, &args))).await?;
        assert!(
            ex.internals.dynamic_dispatch_miss.is_none(),
            "{method} missing"
        );
        Ok(Json::from(reply))
    }

    async fn push(peer: &mut Peer, data: Json) {
        peer.send(Message::Text(data.to_string())).await.unwrap();
    }

    async fn request(listener: &TcpListener) -> (Peer, Json) {
        let (tcp, _) = io(listener.accept()).await.unwrap();
        tcp.set_nodelay(true).unwrap();
        let mut peer = io(accept_async(tcp)).await.unwrap();
        let sub: Json =
            ccxt_pro::serde_json::from_str(frame(&mut peer).await.to_text().unwrap()).unwrap();
        (peer, sub)
    }

    async fn subscribe(listener: &TcpListener, private: bool) -> Peer {
        let (mut peer, sub) = request(listener).await;
        if private {
            assert_eq!(sub["method"], "login");
            assert_eq!(sub["param"]["apiKey"], "loopback");
            assert_eq!(sub["param"]["signature"].as_str().unwrap().len(), 64);
            assert_ne!(sub["param"]["subscribe"], false);
            push(
                &mut peer,
                json!({"channel":"rs.login","data":"success","ts":TS}),
            )
            .await;
        } else {
            assert_eq!(sub["method"], "sub.deal");
            assert_eq!(sub["param"]["symbol"], "BTC_USDT");
        }
        peer
    }

    fn deal(id: Json) -> Json {
        json!({"p":64410.3, "v":5, "T":2, "O":3, "M":1, "t":TS, "i":id})
    }

    fn deals(rows: Json) -> Json {
        json!({"channel":"push.deal","symbol":"BTC_USDT","ts":TS,"data":rows})
    }

    fn fill(id: Json) -> Json {
        json!({"channel":"push.personal.order.deal","ts":TS,"data":{
            "symbol":"BTC_USDT","id":id,"orderId":ORDER,"side":4,"vol":5,"price":64410.3,
            "feeCurrency":"USDT","fee":0.225,"timestamp":TS,"positionMode":1,"isTaker":true
        }})
    }

    fn check_trade(row: &Json, id: i64, field: &str) {
        assert_eq!(row["id"], id.to_string(), "{row}");
        assert_eq!(
            row["info"][field].to_string().trim_matches('"'),
            id.to_string()
        );
        assert_eq!(row["symbol"], SYMBOL);
        assert_eq!(row["timestamp"], TS);
        assert_eq!(row["side"], "sell");
        assert_eq!(row["price"], 64410.3);
        assert_eq!(row["amount"], 5.0);
    }

    #[tokio::test]
    async fn public_trade_ids_survive_replay() {
        let (listener, url, mut ex) = fixture().await;
        let batch = deals(json!([deal(json!(FIRST.to_string())), deal(json!(SECOND))]));
        let (reply, mut peer) =
            tokio::join!(watch(&mut ex, "watch_trades", json!(SYMBOL)), async {
                let mut peer = subscribe(&listener, false).await;
                push(&mut peer, batch.clone()).await;
                peer
            });
        let rows = reply.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 2);
        check_trade(&rows[0], FIRST, "i");
        check_trade(&rows[1], SECOND, "i");
        // A complete replay must not resolve a newUpdates waiter. An actual
        // correction for the same id must still be delivered and replace it.
        push(&mut peer, batch.clone()).await;
        let mut correction = batch["data"][1].clone();
        correction["v"] = json!(6);
        push(&mut peer, deals(json!([correction]))).await;
        let update = watch(&mut ex, "watch_trades", json!(SYMBOL)).await.unwrap();
        assert_eq!(ex.trades[SYMBOL].size(), 2);
        assert_eq!(update.as_array().unwrap().len(), 1);
        assert_eq!(update[0]["id"], SECOND.to_string());
        assert_eq!(update[0]["amount"], 6.0);
        assert_eq!(
            ex.trades[SYMBOL].row(0).at("id").as_str(),
            Some("17517861972")
        );
        // No partial append if a malformed row follows a valid one.
        push(
            &mut peer,
            deals(json!([deal(json!(SECOND + 1)), deal(Json::Null)])),
        )
        .await;
        let err = watch(&mut ex, "watch_trades", json!(SYMBOL))
            .await
            .unwrap_err();
        assert!(err.message.contains("trade id"), "{err}");
        assert_eq!(ex.trades[SYMBOL].size(), 2);
        drop_client(&url);
    }

    #[tokio::test]
    async fn private_fill_ids_are_neither_order_ids_nor_synthetic() {
        let (listener, url, mut ex) = fixture().await;
        let (reply, mut peer) =
            tokio::join!(watch(&mut ex, "watch_my_trades", Json::Null), async {
                let mut peer = subscribe(&listener, true).await;
                push(&mut peer, fill(json!(FIRST))).await;
                peer
            });
        let rows = reply.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        check_trade(&rows[0], FIRST, "id");
        assert_eq!(rows[0]["order"], ORDER.to_string());
        push(&mut peer, fill(json!(SECOND))).await;
        let second = watch(&mut ex, "watch_my_trades", Json::Null).await.unwrap();
        check_trade(&second[0], SECOND, "id");
        push(&mut peer, fill(json!(FIRST))).await;
        push(&mut peer, fill(json!(SECOND))).await;
        let mut corrected = fill(json!(SECOND));
        corrected["data"]["fee"] = json!(0.25);
        push(&mut peer, corrected).await;
        let update = watch(&mut ex, "watch_my_trades", Json::Null).await.unwrap();
        assert_eq!(update[0]["id"], SECOND.to_string());
        assert_eq!(update[0]["fee"]["cost"], 0.25);
        let cache = ex.myTrades.as_ref().unwrap();
        assert_eq!(cache.size(), 2);
        assert_eq!(cache.row(0).at("id").as_str(), Some("17517861972"));
        push(&mut peer, fill(Json::Null)).await;
        let err = watch(&mut ex, "watch_my_trades", Json::Null)
            .await
            .unwrap_err();
        assert!(err.message.contains("trade id"), "{err}");
        assert_eq!(ex.myTrades.as_ref().unwrap().size(), 2);
        // The shared REST parser must not reconstruct a private fill id from
        // timestamp/price/quantity when history repair lacks the original id.
        let mut missing = fill(Json::Null)["data"].clone();
        missing.as_object_mut().unwrap().remove("id");
        let Value::Dict(raw) = Value::from(missing) else {
            unreachable!()
        };
        let parsed = ex.parent.parse_trade(raw, None);
        assert_eq!(parsed["id"], Value::Null);
        drop_client(&url);
    }

    fn position(side: i64, version: i64, size: i64) -> Json {
        json!({"channel":"push.personal.position","ts":TS+version,"data":{
            "symbol":"BTC_USDT","positionId":ORDER+side,"positionType":side,"openType":1,
            "state":if size == 0 {3} else {1},"holdVol":size,"openAvgPrice":45000.5,
            "pnl":100.5,"im":2250.025,"leverage":20,"updateTime":TS+version,"version":version
        }})
    }

    #[tokio::test]
    async fn login_failure_never_publishes_private_data() {
        for method in ["watch_my_trades", "watch_positions"] {
            let (listener, url, mut ex) = fixture().await;
            let (reply, _peer) = tokio::join!(watch(&mut ex, method, Json::Null), async {
                let (mut peer, request) = request(&listener).await;
                assert_eq!(request["method"], "login");
                push(&mut peer, position(1, 1, 5)).await;
                push(&mut peer, fill(json!(FIRST))).await;
                push(
                    &mut peer,
                    json!({"channel":"rs.error","data":"login failed","ts":TS}),
                )
                .await;
                peer
            });
            let error = reply.unwrap_err();
            assert!(error.is("AuthenticationError"), "{error}");
            assert!(ex.positions.is_none() && ex.myTrades.is_none());
            drop_client(&url);
        }
    }

    #[tokio::test]
    async fn fills_and_positions_share_one_login_without_overwriting_filters() {
        let (listener, url, mut ex) = fixture().await;
        let (first, mut peer) =
            tokio::join!(watch(&mut ex, "watch_my_trades", json!(SYMBOL)), async {
                let mut peer = subscribe(&listener, true).await;
                push(&mut peer, fill(json!(FIRST))).await;
                peer
            });
        check_trade(&first.unwrap()[0], FIRST, "id");
        push(&mut peer, position(1, 1, 8)).await;
        let positions = watch(&mut ex, "watch_positions", Json::Null).await.unwrap();
        assert_eq!(positions[0]["contracts"], 8.0);
        push(&mut peer, fill(json!(SECOND))).await;
        let second = watch(&mut ex, "watch_my_trades", Json::Null).await.unwrap();
        check_trade(second.as_array().unwrap().last().unwrap(), SECOND, "id");
        // No second login or personal.filter may precede the control pong.
        barrier(&mut peer).await;
        drop_client(&url);
    }

    #[tokio::test]
    async fn positions_only_from_authenticated_deltas_and_fresh_after_reconnect() {
        let (listener, url, mut ex) = fixture().await;
        assert_eq!(ex.has["watchPositions"], Value::Bool(true));
        let (reply, mut peer) =
            tokio::join!(watch(&mut ex, "watch_positions", Json::Null), async {
                let mut peer = subscribe(&listener, true).await;
                push(
                    &mut peer,
                    json!({"channel":"push.personal.position","data":[]}),
                )
                .await;
                push(&mut peer, position(1, 1, 10)).await;
                peer
            });
        let rows = reply.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["id"], (ORDER + 1).to_string());
        assert_eq!(rows[0]["symbol"], SYMBOL);
        assert_eq!(rows[0]["timestamp"], TS + 1);
        assert_eq!(rows[0]["unrealizedPnl"], 100.5);
        assert_eq!(rows[0]["side"], "long");
        assert_eq!(rows[0]["contracts"], 10.0);
        for (side, version, size, direction) in
            [(2, 1, 3, "short"), (1, 2, 4, "long"), (1, 3, 0, "long")]
        {
            push(&mut peer, position(side, version, size)).await;
            let delta = watch(&mut ex, "watch_positions", Json::Null).await.unwrap();
            assert_eq!(delta.as_array().unwrap().len(), 1);
            assert_eq!(delta[0]["contracts"], size as f64);
            assert_eq!(delta[0]["side"], direction);
            assert_eq!(delta[0]["info"]["version"], version);
            assert_eq!(ex.positions.as_ref().unwrap().size(), 2);
        }
        // A delayed pre-close update must not resurrect a closed position,
        // even if it has the same millisecond as the close.
        let mut stale = position(1, 2, 4);
        stale["data"]["updateTime"] = json!(TS + 3);
        push(&mut peer, stale).await;
        push(&mut peer, position(1, 1, 10)).await;
        push(&mut peer, position(2, 4, 2)).await;
        let next = watch(&mut ex, "watch_positions", Json::Null).await.unwrap();
        assert_eq!(next[0]["side"], "short");
        assert_eq!(next[0]["contracts"], 2.0);
        // Suspend the consumer after registering the watch. Let the socket
        // queue one last frame and close before the consumer resumes. Reading
        // this backlog must not create a phantom replacement for the URL.
        {
            let pending = watch(&mut ex, "watch_positions", Json::Null);
            tokio::pin!(pending);
            assert!(futures::poll!(pending.as_mut()).is_pending());
            assert!(get_client(&url).unwrap().has_pending_futures());
            push(&mut peer, position(2, 5, 1)).await;
            peer.close(None).await.unwrap();
            io(async {
                while get_client(&url).is_some() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let err = pending.await.unwrap_err();
            assert!(err.is("NetworkError"), "{err}");
        }
        assert!(get_client(&url).is_none());
        ex.newUpdates = Value::Bool(false);
        let (reply, mut peer) =
            tokio::join!(watch(&mut ex, "watch_positions", Json::Null), async {
                let mut peer = subscribe(&listener, true).await;
                push(&mut peer, position(1, 4, 8)).await;
                peer
            });
        let fresh = reply.unwrap();
        assert_eq!(
            fresh.as_array().unwrap().len(),
            1,
            "pre-disconnect short leaked"
        );
        assert_eq!(fresh[0]["contracts"], 8.0);
        assert_eq!(ex.positions.as_ref().unwrap().size(), 1);
        let mut eth = position(1, 5, 9);
        eth["data"]["symbol"] = json!("ETH_USDT");
        push(&mut peer, eth).await;
        push(&mut peer, position(1, 6, 7)).await;
        let filtered = watch(&mut ex, "watch_positions", json!([SYMBOL]))
            .await
            .unwrap();
        assert_eq!(filtered.as_array().unwrap().len(), 1);
        assert_eq!(filtered[0]["contracts"], 7.0);
        // A completed global watch must not have been resolved again while
        // only the symbol-specific watch was waiting.
        ex.newUpdates = Value::Bool(true);
        push(&mut peer, position(1, 7, 6)).await;
        let latest = watch(&mut ex, "watch_positions", Json::Null).await.unwrap();
        assert_eq!(latest[0]["contracts"], 6.0);
        drop_client(&url);
    }
}

#[cfg(feature = "gate")]
mod depth {
    use super::*;
    use ccxt_pro::{types::OrderBook, Gate};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    const TS: i64 = 1_780_000_000_000;

    enum Market {
        Gate(Box<Gate>),
        Mexc(Box<Mexc>),
    }

    struct Fixture {
        ws: TcpListener,
        rest: TcpListener,
        url: String,
        gate: bool,
    }

    impl Fixture {
        async fn new(gate: bool) -> (Self, Market) {
            let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rest = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", ws.local_addr().unwrap());
            let http = format!("http://{}", rest.local_addr().unwrap());
            let config = Value::from(json!({
                "enableRateLimit":false,
                "urls":{"api":{"swap":{"usdt":url},"public":{"futures":http},
                    "ws":{"swap":url},"contract":{"public":http}}},
                "markets":[{"symbol":SYMBOL,"id":"BTC_USDT","type":"swap","spot":false,
                    "swap":true,"contract":true,"linear":true,"contractSize":0.001,
                    "settle":"USDT","settleId":"USDT","base":"BTC","quote":"USDT"}]
            }));
            let market = if gate {
                Market::Gate(Box::new(Gate::new(config)))
            } else {
                Market::Mexc(Box::new(Mexc::new(config)))
            };
            let (ex, socket_key, rest_key): (&ccxt_pro::Exchange, _, _) = match &market {
                Market::Gate(ex) => (ex, ("swap", "usdt"), ("public", "futures")),
                Market::Mexc(ex) => (ex, ("ws", "swap"), ("contract", "public")),
            };
            assert!(ex.markets.as_ref().unwrap().contains_key(SYMBOL));
            let api = &ex.urls["api"];
            assert_eq!(
                api.at(socket_key.0).at(socket_key.1).as_str(),
                Some(url.as_str())
            );
            assert_eq!(
                api.at(rest_key.0).at(rest_key.1).as_str(),
                Some(http.as_str())
            );
            (
                Self {
                    ws,
                    rest,
                    url,
                    gate,
                },
                market,
            )
        }

        async fn subscribe(&self) -> Peer {
            let (stream, _) = io(self.ws.accept()).await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut peer = io(accept_async(stream)).await.unwrap();
            self.ack(&mut peer).await;
            peer
        }

        async fn ack(&self, peer: &mut Peer) {
            let sub: Json =
                ccxt_pro::serde_json::from_str(frame(peer).await.to_text().unwrap()).unwrap();
            eprintln!("subscribe {sub}");
            let ack = if self.gate {
                assert_eq!(sub["event"], "subscribe");
                assert_eq!(sub["channel"], "futures.order_book_update");
                assert_eq!(sub["payload"][0], "BTC_USDT");
                json!({"id":sub["id"],"event":"subscribe","channel":sub["channel"],"result":{"status":"success"}})
            } else {
                assert_eq!(sub["method"], "sub.depth");
                assert_eq!(sub["param"]["symbol"], "BTC_USDT");
                json!({"channel":"rs.sub.depth","data":"success","ts":TS})
            };
            peer.send(Message::Text(ack.to_string())).await.unwrap();
        }

        async fn delta(&self, peer: &mut Peer, first: i64, last: i64, size: i64) {
            let message = if self.gate {
                json!({"channel":"futures.order_book_update","event":"update",
                    "result":{"s":"BTC_USDT","U":first,"u":last,"t":TS+last,
                        "b":[{"p":"101","s":size}],"a":[{"p":"104","s":0}]}})
            } else {
                json!({"channel":"push.depth","symbol":"BTC_USDT","ts":TS+last,
                    "data":{"begin":first,"end":last,"version":last,
                        "bids":[[101,size,1]],"asks":[[104,0,0]]}})
            };
            peer.send(Message::Text(message.to_string())).await.unwrap();
        }

        async fn request(&self) -> TcpStream {
            let (stream, _) = io(self.rest.accept()).await.unwrap();
            let mut http = BufReader::new(stream);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                assert!(io(http.read_line(&mut request)).await.unwrap() > 0);
            }
            let path = request.lines().next().unwrap();
            eprintln!("snapshot {path}");
            assert!(path.starts_with("GET ") && path.contains("BTC_USDT"));
            if self.gate {
                assert!(path.contains("order_book") && path.contains("with_id=true"));
            } else {
                assert!(path.contains("/depth/"));
            }
            http.into_inner()
        }

        async fn snapshot(&self, nonce: i64) {
            self.respond(self.request().await, nonce).await;
        }

        async fn respond(&self, http: TcpStream, nonce: i64) {
            let body = if self.gate {
                json!({"current":TS/1000,"id":nonce,"bids":[{"p":"100","s":2}],
                    "asks":[{"p":"104","s":3},{"p":"105","s":4}]})
            } else {
                json!({"success":true,"code":0,"data":{"timestamp":TS,"version":nonce,
                    "bids":[[100,2,1]],"asks":[[104,3,1],[105,4,1]]}})
            };
            self.respond_json(http, body).await;
        }

        async fn respond_json(&self, mut http: TcpStream, sample: Json) {
            let body = sample.to_string();
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
            http.write_all(response.as_bytes()).await.unwrap();
        }
    }

    impl Market {
        async fn watch(&mut self) -> ccxt_pro::Result<OrderBook> {
            let result = io(async {
                match self {
                    Self::Gate(ex) => ex.watch_order_book(SYMBOL, Some(20), ()).await,
                    Self::Mexc(ex) => ex.watch_order_book(SYMBOL, Some(20), ()).await,
                }
            })
            .await;
            eprintln!(
                "watch returned {:?}",
                result
                    .as_ref()
                    .map(|ob| (ob.nonce, ob.timestamp, &ob.bids, &ob.asks))
            );
            result
        }
    }

    fn check(ob: OrderBook, last: i64, size: i64) {
        assert_eq!(ob.symbol.as_deref(), Some(SYMBOL));
        assert_eq!(ob.nonce, Some(last));
        assert_eq!(ob.timestamp, Some(TS + last));
        assert_eq!(ob.bids, [[101., size as f64], [100., 2.]]);
        assert_eq!(ob.asks, [[105., 4.]]);
    }

    async fn run(gate: bool, first: i64) {
        let (fx, mut market) = Fixture::new(gate).await;
        let (ob, mut peer) = tokio::join!(market.watch(), async {
            let mut peer = fx.subscribe().await;
            fx.delta(&mut peer, first, 103, 7).await;
            fx.snapshot(100).await;
            peer
        });
        check(ob.unwrap(), 103, 7);
        fx.delta(&mut peer, 101, 103, 99).await;
        fx.delta(&mut peer, 104, 104, 8).await;
        check(market.watch().await.unwrap(), 104, 8);
        fx.delta(&mut peer, 106, 106, 9).await;
        assert!(market.watch().await.unwrap_err().is("ChecksumError"));
        let (ob, ()) = tokio::join!(market.watch(), async {
            fx.ack(&mut peer).await;
            fx.delta(&mut peer, 111, 112, 10).await;
            fx.snapshot(110).await;
        });
        check(ob.unwrap(), 112, 10);
        peer.close(None).await.unwrap();
        assert!(market.watch().await.unwrap_err().is("NetworkError"));
        // The next delta *looks* contiguous with the old book. It must still
        // wait for its own snapshot and not inherit levels from the old socket.
        let (ob, _new_peer) = tokio::join!(market.watch(), async {
            let mut peer = fx.subscribe().await;
            fx.delta(&mut peer, 113, 114, 11).await;
            fx.snapshot(112).await;
            peer
        });
        check(ob.unwrap(), 114, 11);
        drop_client(&fx.url);
    }

    #[tokio::test]
    async fn gate_snapshot_keeps_milliseconds_through_reconnect() {
        let (fx, mut market) = Fixture::new(true).await;
        // Rounded seconds can disagree with the more precise microsecond clock.
        for (i, (current, micros, offset)) in [
            (json!(1780000000.766), json!(1780000000765649_i64), 765),
            (json!(1780000000.765), Json::Null, 765),
            (Json::Null, json!("1780000000001999"), 1),
            (json!(1780000000), Json::Null, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let seq = 1000 + i as i64 * 2;
            let (book, mut peer) = tokio::join!(market.watch(), async {
                let mut peer = fx.subscribe().await;
                // The entire buffered update is covered. Publish the REST timestamp.
                fx.delta(&mut peer, seq - 2, seq - 1, 9).await;
                let mut body =
                    json!({"id":seq,"bids":[{"p":"100","s":2}],"asks":[{"p":"105","s":4}]});
                if !current.is_null() {
                    body["current"] = current;
                }
                if !micros.is_null() {
                    body["current_us"] = micros;
                }
                fx.respond_json(fx.request().await, body).await;
                peer
            });
            let book = book.unwrap();
            assert_eq!(book.nonce, Some(seq));
            assert_eq!(book.timestamp, Some(TS + offset));
            assert_eq!(
                book.datetime.as_deref(),
                Some(format!("2026-05-28T20:26:40.{offset:03}Z").as_str())
            );
            fx.delta(&mut peer, seq + 1, seq + 1, 7).await;
            check(market.watch().await.unwrap(), seq + 1, 7);
            peer.close(None).await.unwrap();
            assert!(market.watch().await.unwrap_err().is("NetworkError"));
        }
        drop_client(&fx.url);
    }

    #[tokio::test]
    async fn mexc_limit_preserves_deep_levels_and_resets_on_reconnect() {
        let (fx, market) = Fixture::new(false).await;
        let Market::Mexc(mut ex) = market else {
            unreachable!()
        };
        for seq in [100, 104] {
            let (book, mut peer) = tokio::join!(
                io(ex.watch_order_book(SYMBOL, Some(2), ())),
                async {
                    let mut peer = fx.subscribe().await;
                    fx.delta(&mut peer, seq, seq + 1, 7).await;
                    let snapshot = json!({"success":true,"code":0,"data":{"timestamp":TS,"version":seq,
                    "bids":[[100,2,1],[99,3,1],[98,seq,1]],"asks":[[105,4,1],[106,5,1],[107,6,1],[108,seq,1]]}});
                    fx.respond_json(fx.request().await, snapshot).await;
                    peer
                }
            );
            let book = book.unwrap();
            assert_eq!(book.nonce, Some(seq + 1));
            assert_eq!(book.bids, [[101., 7.], [100., 2.]]);
            assert_eq!(book.asks, [[105., 4.], [106., 5.]]);
            // Change an unseen price level. The next call asks for a different view.
            let hidden = json!({"channel":"push.depth","symbol":"BTC_USDT","ts":TS+seq+2,
                "data":{"begin":seq+2,"end":seq+2,"version":seq+2,
                    "bids":[[99,8,1]],"asks":[[107,9,1]]}});
            peer.send(Message::Text(hidden.to_string())).await.unwrap();
            let small = io(ex.watch_order_book(SYMBOL, Some(1), ())).await.unwrap();
            assert_eq!(small.bids, [[101., 7.]]);
            assert_eq!(small.asks, [[105., 4.]]);
            assert_eq!(small.timestamp, Some(TS + seq + 2));
            let promote = json!({"channel":"push.depth","symbol":"BTC_USDT","ts":TS+seq+3,
                "data":{"begin":seq+3,"end":seq+3,"version":seq+3,
                    "bids":[[101,0,0],[100,0,0]],"asks":[[105,0,0],[106,0,0]]}});
            peer.send(Message::Text(promote.to_string())).await.unwrap();
            let full = io(ex.watch_order_book(SYMBOL, None, ())).await.unwrap();
            assert_eq!(full.nonce, Some(seq + 3));
            assert_eq!(full.bids, [[99., 8.], [98., seq as f64]]);
            assert_eq!(full.asks, [[107., 9.], [108., seq as f64]]);
            peer.close(None).await.unwrap();
            assert!(io(ex.watch_order_book(SYMBOL, Some(2), ()))
                .await
                .unwrap_err()
                .is("NetworkError"));
        }
        drop_client(&fx.url);
    }

    #[tokio::test]
    async fn gate_next_sequence() {
        run(true, 101).await;
    }
    #[tokio::test]
    async fn gate_overlap() {
        run(true, 100).await;
    }
    #[tokio::test]
    async fn mexc_batch() {
        run(false, 101).await;
    }

    #[tokio::test]
    async fn behind_snapshot_is_bounded_and_next_call_resubscribes() {
        for gate in [true, false] {
            let (fx, mut market) = Fixture::new(gate).await;
            let (ob, mut peer) = tokio::join!(market.watch(), async {
                let mut peer = fx.subscribe().await;
                fx.delta(&mut peer, 105, 106, 7).await;
                for _ in 0..3 {
                    fx.snapshot(100).await;
                }
                peer
            });
            assert!(ob.unwrap_err().message.contains("failed to synchronize"));
            let (ob, ()) = tokio::join!(market.watch(), async {
                fx.ack(&mut peer).await;
                fx.delta(&mut peer, 111, 112, 10).await;
                fx.snapshot(100).await;
                fx.snapshot(110).await;
            });
            check(ob.unwrap(), 112, 10);
            drop_client(&fx.url);
        }
    }

    #[tokio::test]
    async fn stale_http_cannot_publish_after_ws_disconnect() {
        for gate in [true, false] {
            let (fx, mut market) = Fixture::new(gate).await;
            let (ob, ()) = tokio::join!(market.watch(), async {
                let mut peer = fx.subscribe().await;
                fx.delta(&mut peer, 101, 103, 7).await;
                let http = fx.request().await;
                peer.close(None).await.unwrap();
                io(async {
                    while get_client(&fx.url).is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                fx.respond(http, 100).await;
            });
            assert!(ob.unwrap_err().is("NetworkError"));
            let (ob, _peer) = tokio::join!(market.watch(), async {
                let mut peer = fx.subscribe().await;
                fx.delta(&mut peer, 104, 104, 9).await;
                fx.snapshot(103).await;
                peer
            });
            check(ob.unwrap(), 104, 9);
            drop_client(&fx.url);
        }
    }

    #[tokio::test]
    async fn mexc_checks_every_buffered_range() {
        let (fx, mut market) = Fixture::new(false).await;
        let Market::Mexc(ex) = &mut market else {
            unreachable!()
        };
        std::sync::Arc::make_mut(&mut ex.options).insert(
            "watchOrderBook".into(),
            Value::from(json!({"snapshotDelay":2,"snapshotMaxRetries":1})),
        );
        let (ob, mut peer) = tokio::join!(market.watch(), async {
            let mut peer = fx.subscribe().await;
            fx.delta(&mut peer, 101, 101, 3).await;
            fx.delta(&mut peer, 103, 103, 7).await;
            fx.delta(&mut peer, 104, 104, 8).await;
            fx.snapshot(100).await;
            peer
        });
        assert!(ob.unwrap_err().message.contains("failed to synchronize"));
        let (ob, ()) = tokio::join!(market.watch(), async {
            fx.ack(&mut peer).await;
            fx.delta(&mut peer, 100, 110, 45).await;
            fx.delta(&mut peer, 109, 112, 13).await;
            fx.delta(&mut peer, 112, 114, 19).await;
            fx.snapshot(110).await;
        });
        check(ob.unwrap(), 114, 19);
        drop_client(&fx.url);
    }

    #[tokio::test]
    async fn gateway_dispatch_preserves_levels_timestamp_and_sequence() {
        use ccxt_pro::{runtime::call_typed, ExchangeBase};
        let args = [
            Value::from(SYMBOL),
            Value::from(20i64),
            Value::from(json!({})),
        ];
        for gate in [true, false] {
            let (fx, mut market) = Fixture::new(gate).await;
            let (raw, _peer) = tokio::join!(
                io(async {
                    match &mut market {
                        Market::Gate(ex) => {
                            call_typed(ex.call_dynamic("watch_order_book", &args)).await
                        }
                        Market::Mexc(ex) => {
                            call_typed(ex.call_dynamic("watch_order_book", &args)).await
                        }
                    }
                }),
                async {
                    let mut peer = fx.subscribe().await;
                    fx.delta(&mut peer, 101, 103, 7).await;
                    fx.snapshot(100).await;
                    peer
                }
            );
            let snapshot = raw.unwrap();
            if !gate {
                // A bounded view should not allocate another persistent book per frame.
                assert!(matches!(snapshot.at("bids"), Value::Arr(_)));
                assert!(matches!(snapshot.at("asks"), Value::Arr(_)));
            }
            let data = Json::from(snapshot);
            assert_eq!(data["timestamp"].as_u64(), Some((TS + 103) as u64));
            assert_eq!(data["nonce"].as_u64(), Some(103));
            assert_eq!(data["bids"][0][0].as_f64(), Some(101.0));
            assert_eq!(data["asks"][0][0].as_f64(), Some(105.0));
            drop_client(&fx.url);
        }
    }

    #[tokio::test]
    async fn gate_muted_checksum_still_rebuilds_on_gap() {
        let (fx, mut market) = Fixture::new(true).await;
        let Market::Gate(ex) = &mut market else {
            unreachable!()
        };
        std::sync::Arc::make_mut(&mut ex.options).insert(
            "watchOrderBook".into(),
            Value::from(json!({"checksum":false})),
        );
        let (ob, mut peer) = tokio::join!(market.watch(), async {
            let mut peer = fx.subscribe().await;
            fx.delta(&mut peer, 101, 103, 7).await;
            fx.snapshot(100).await;
            peer
        });
        check(ob.unwrap(), 103, 7);
        fx.delta(&mut peer, 109, 110, 15).await;
        let (ob, ()) = tokio::join!(market.watch(), fx.snapshot(108));
        check(ob.unwrap(), 110, 15);
        drop_client(&fx.url);
    }

    #[tokio::test]
    async fn deltas_arriving_during_the_rest_request_precede_publication() {
        for gate in [true, false] {
            let (fx, mut market) = Fixture::new(gate).await;
            let (ob, _peer) = tokio::join!(market.watch(), async {
                let mut peer = fx.subscribe().await;
                fx.delta(&mut peer, 101, 103, 7).await;
                let http = fx.request().await;
                fx.delta(&mut peer, 104, 105, 13).await;
                barrier(&mut peer).await;
                // The reader's control pong proves it consumed the preceding delta.
                fx.respond(http, 100).await;
                peer
            });
            check(ob.unwrap(), 105, 13);
            drop_client(&fx.url);
        }
    }
}

#[test]
fn mexc_balance_uses_envelope_time_only_when_row_time_is_missing() {
    use ccxt_pro::pro::ws_client::{client_value, ClientHandle};
    const URL: &str = "ws://127.0.0.1:1/mexc-balance-time";
    let mut ex = Mexc::new(Value::from(json!({})));
    let client = ClientHandle::from_value(&client_value(URL));
    let at = 1_775_666_788_900_i64;
    for (envelope, row, expected) in [
        (json!({"ts":at}), json!({}), Some(at)),
        (json!({"createTime":at}), json!({}), Some(at)),
        (json!({"ts":at}), json!({"time":at-1}), Some(at - 1)),
        (json!({}), json!({}), None),
    ] {
        let mut event = envelope;
        let mut data = json!({"currency":"USDT","availableBalance":"11.0","frozenBalance":"0.01"});
        data.as_object_mut()
            .unwrap()
            .extend(row.as_object().unwrap().clone());
        event["channel"] = json!("push.personal.asset");
        event["data"] = data;
        let Value::Dict(message) = Value::from(event) else {
            unreachable!()
        };
        ex.handle_balance(client.clone(), message);
        assert_eq!(ex.balance["swap"].at("timestamp").as_i64(), expected);
    }
    drop_client(URL);
}

#[cfg(feature = "bybit")]
#[test]
fn bybit_wallet_preserves_creation_time_without_replacing_explicit_ts() {
    use ccxt_pro::pro::ws_client::{client_value, ClientHandle};
    use ccxt_pro::Bybit;
    const URL: &str = "ws://127.0.0.1:1/bybit-balance-time";
    let mut ex = Bybit::new(Value::from(json!({})));
    let client = ClientHandle::from_value(&client_value(URL));
    let at = 1_775_666_788_900_i64;
    for (mut event, expected) in [
        (json!({"creationTime":at}), Some(at)),
        (json!({"creationTime":at, "ts":at-1}), Some(at - 1)),
        (json!({"ts":at}), Some(at)),
        (json!({}), None),
    ] {
        event["topic"] = json!("wallet");
        event["data"] = json!([{"accountType":"UNIFIED","coin":[{"coin":"USDT","walletBalance":"11.00","locked":"1.00","equity":"11.00"}]}]);
        let Value::Dict(message) = Value::from(event) else {
            unreachable!()
        };
        ex.handle_balance(client.clone(), message);
        assert_eq!(ex.balance["unified"].at("timestamp").as_i64(), expected);
    }
    drop_client(URL);
}
