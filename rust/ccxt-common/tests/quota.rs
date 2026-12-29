use ccxt_common::{
    exchange::{
        quota::{self, Denied, Feedback, Governor, Permit, Request, Scope},
        BaseCore, ExchangeRuntime,
    },
    Exchange, Value,
};
use futures::future::BoxFuture;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

#[derive(Clone, Default)]
struct Count(Arc<Mutex<(Vec<Request>, usize, Vec<Feedback>)>>);

impl Governor for Count {
    fn reserve(&self, request: Request) -> BoxFuture<'_, Result<Box<dyn Permit>, Denied>> {
        self.0.lock().unwrap().0.push(request);
        Box::pin(async move { Ok(Box::new(self.clone()) as Box<dyn Permit>) })
    }
}
impl Permit for Count {
    fn dispatch(&mut self, read: bool) -> Result<(), Denied> {
        assert!(read);
        self.0.lock().unwrap().1 += 1;
        Ok(())
    }
    fn observe(&self, feedback: Feedback) {
        self.0.lock().unwrap().2.push(feedback);
    }
}

#[tokio::test]
async fn generated_throttle_hands_off_once_and_only_safe_numbers_reach_the_governor() {
    let count = Count::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/fake?sample=excluded",
        listener.local_addr().unwrap()
    );
    let upstream = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            while !buf.ends_with(b"\r\n\r\n") {
                buf.push(stream.read_u8().await.unwrap());
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\nRetry-After: 17\r\nX-RateLimit-Scope: account\r\nX-MBX-Used-Weight-1m: 22\r\nSet-Cookie: excluded=demo\r\n\r\n{}").await.unwrap();
        }
    });
    let mut core = BaseCore::new(Exchange::new(None));
    core.internals.http_client = Some(reqwest::Client::builder().no_proxy().build().unwrap());
    core.enableRateLimit = Value::Bool(true);
    core.rateLimit = Value::Int(60_000);
    timeout(
        Duration::from_secs(4),
        quota::run(Arc::new(count.clone()), async {
            for _ in 0..2 {
                core.throttle(&[Value::Int(3)]).await;
                core.fetch(Value::from(url.clone()), &[]).await;
            }
        }),
    )
    .await
    .unwrap();
    upstream.await.unwrap();
    let log = count.0.lock().unwrap();
    assert_eq!((log.0.len(), log.1, log.2.len()), (2, 2, 2));
    assert!(log
        .0
        .iter()
        .all(|request| matches!(request, Request::Http { weight: 3, .. })));
    for evidence in &log.2 {
        assert_eq!(evidence.scope, Scope::Account);
        assert_eq!(evidence.weight_1m, Some(22));
        assert_eq!(evidence.retry_seconds, Some(17));
        assert!(!format!("{evidence:?}").contains("excluded"));
    }
}
