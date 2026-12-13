//! **The asynchronous client** (feature `async`), over a stub that speaks the wire the blocking client's own tests use. Every test here is the asynchronous half of a property the blocking client
//! already holds, plus the three the asynchronous one adds: a dropped call is never sent again, a stream's `next()` is cancel-safe, and a bench carries its acts in the order they were called.
#![cfg(feature = "async")]

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bentrix::{aio, Error};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// What the stub answers: after `delay`, a JSON-RPC `result` - or, for `Never`, nothing at all (the request is read and the connection held).
enum Reply {
    After(Duration, Value),
    Never,
}

/// One request the stub saw: its raw bytes, its parsed JSON-RPC body.
#[derive(Clone)]
struct Seen {
    raw: Vec<u8>,
    body: Value,
}

struct Stub {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl Stub {
    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
    fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

fn structured(v: Value) -> Reply {
    Reply::After(Duration::ZERO, json!({"structuredContent": v}))
}

fn refusal(machine: &str) -> Reply {
    Reply::After(Duration::ZERO, json!({"isError": true, "content": [{"type": "text", "text": machine}], "_meta": {"bentrix/machine": machine}}))
}

/// A stub server on loopback: `answer(n, body)` decides the n-th request's reply (n counts from 0).
async fn stub(answer: impl Fn(usize, &Value) -> Reply + Send + Sync + 'static) -> Stub {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let answer = Arc::new(answer);
    let (s, f, p) = (seen.clone(), in_flight.clone(), peak.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut conn, _)) = listener.accept().await else { return };
            let (s, f, p, answer) = (s.clone(), f.clone(), p.clone(), answer.clone());
            tokio::spawn(async move {
                let mut got = Vec::new();
                let mut buf = [0u8; 65536];
                let end = |got: &[u8]| got.windows(4).position(|w| w == b"\r\n\r\n");
                loop {
                    let n = conn.read(&mut buf).await.unwrap_or(0);
                    got.extend_from_slice(&buf[..n]);
                    if let Some(i) = end(&got) {
                        let head = String::from_utf8_lossy(&got[..i]).to_lowercase();
                        let len: usize = head.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|v| v.trim().parse().ok()).unwrap_or(0);
                        if got.len() >= i + 4 + len {
                            break;
                        }
                    }
                    if n == 0 {
                        return;
                    }
                }
                let body: Value = serde_json::from_slice(&got[end(&got).unwrap() + 4..]).unwrap();
                let n = {
                    let mut seen = s.lock().unwrap();
                    seen.push(Seen { raw: got.clone(), body: body.clone() });
                    seen.len() - 1
                };
                let now = f.fetch_add(1, Ordering::SeqCst) + 1;
                p.fetch_max(now, Ordering::SeqCst);
                match answer(n, &body) {
                    Reply::Never => tokio::time::sleep(Duration::from_millis(1500)).await,
                    Reply::After(delay, result) => {
                        tokio::time::sleep(delay).await;
                        let text = json!({"jsonrpc": "2.0", "id": body["id"], "result": result}).to_string();
                        let _ = conn.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}", text.len()).as_bytes()).await;
                    }
                }
                f.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    Stub { url: format!("http://127.0.0.1:{port}/mcp"), seen, in_flight, peak }
}

/// A test that waits on a stream is bounded, so a client that loses its wake-up fails the test instead of hanging the run.
async fn bounded<T>(what: &str, f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f).await.unwrap_or_else(|_| panic!("{what} hung: a wake-up was lost"))
}

fn assert_send<T: Send>(_: &T) {}
fn assert_send_sync_clone<T: Send + Sync + Clone>() {}
fn assert_send_sync<T: Send + Sync>() {}

/// A page of a stream, wrapped the way a resource read answers.
fn resource(v: Value) -> Reply {
    Reply::After(Duration::ZERO, json!({"contents": [{"text": v.to_string()}]}))
}

/// **A passing refusal does not end a stream, and a rewind is said** - the blocking client's own guard, asked of the asynchronous one over the same five answers: the first item is handed,
/// the `busy` and the `expired` are asked again, the rewind ends the stream with its cursor, and the item after it is never handed.
///
/// Mutations (2026-12-05), each red: the retry in `Watch`'s request removed (the `busy` ended the stream); `rewound` ignored by `watch_page` (the item after it was handed).
#[tokio::test]
async fn a_stream_asks_again_when_busy_and_ends_on_a_rewind_with_its_cursor() {
    let pages = [
        refusal("busy"),
        structured(json!({"items": [1], "next": "c1"})),
        refusal("expired"),
        structured(json!({"items": [], "next": "c0", "rewound": true})),
        structured(json!({"items": [2], "next": "c2"})),
    ];
    let served = std::sync::Mutex::new(pages.into_iter().map(Some).collect::<Vec<_>>());
    let s = stub(move |n, _| served.lock().unwrap().get_mut(n).and_then(Option::take).unwrap_or(Reply::Never)).await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let mut w = client.watch("bentrix://x", json!({}), None, Some(std::time::Duration::from_millis(10)));
    let mut got = Vec::new();
    while let Some(item) = bounded("the stream", w.next()).await {
        got.push(item);
    }
    assert_eq!(got.first(), Some(&Ok(json!(1))), "the busy answer ended the stream: {got:?}");
    assert_eq!(got.get(1), Some(&Err(Error::Rewound { uri: "bentrix://x".into(), cursor: Some("c0".into()) })), "the rewind was not said: {got:?}");
    assert_eq!(got.len(), 2, "the stream went on after the rewind: {got:?}");
}

/// **A call that runs out of time is `Error::Timeout`, says it may have been carried out, and is never sent again** (the review's A-6): over a server that reads the request and never answers,
/// the answer is `Timeout` after the allowance and the server has received ONE request, even after the time it would have taken to resend.
///
/// Mutation: the timeout mapped to `Other` - red; a retry on `Timeout` in `rpc_timed` - red (two requests).
#[tokio::test]
async fn a_call_that_runs_out_of_time_is_a_timeout_and_is_never_sent_again() {
    let s = stub(|_, _| Reply::Never).await;
    let client = aio::Client::new(s.url.clone(), "tok").with_timeout(Duration::from_millis(150));
    let got = client.call("order_market", json!({"symbol": "XAUUSD"})).await;
    assert!(matches!(&got, Err(Error::Timeout(m)) if m.contains("may have been carried out")), "{got:?}");
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(s.count(), 1, "the request was sent again after the timeout");
}

/// **A call dropped by its caller is not sent again either** (A-6): a future dropped while the request is on the wire is the same as one that timed out - one request, ever.
#[tokio::test]
async fn a_dropped_call_is_never_sent_again() {
    let s = stub(|_, _| Reply::Never).await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let raced = tokio::time::timeout(Duration::from_millis(150), client.call("order_market", json!({"symbol": "XAUUSD"}))).await;
    assert!(raced.is_err(), "the stub answers nothing");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(s.count(), 1, "a dropped call was sent again");
}

/// **`next()` is cancel-safe** (A-7): a `next()` dropped while its `wait_for` is on the wire loses no item, repeats none and sends nothing a second time - the next `next()` takes up the
/// request already in flight.
///
/// Mutation: the request held in a local of `next()` instead of the `Watch` - red (a second `wait_for`, and the first page's items are lost).
#[tokio::test]
async fn a_dropped_next_loses_nothing_and_repeats_nothing() {
    let s = stub(|_, _| Reply::After(Duration::from_millis(400), json!({"structuredContent": {"items": [1, 2], "next": "c2"}}))).await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let mut w = client.watch("bentrix://x", json!({}), None, Some(std::time::Duration::from_millis(10)));
    for _ in 0..2 {
        assert!(tokio::time::timeout(Duration::from_millis(100), w.next()).await.is_err(), "the page is not due yet");
    }
    // A stream that lost its request in flight would wait for a wake-up that never comes: a bound turns that hang into a failure.
    let first = tokio::time::timeout(Duration::from_secs(3), w.next()).await.expect("next() hung: the request in flight was lost");
    assert_eq!(first, Some(Ok(json!(1))));
    let second = tokio::time::timeout(Duration::from_secs(3), w.next()).await.expect("next() hung");
    assert_eq!(second, Some(Ok(json!(2))));
    assert_eq!(s.count(), 1, "a dropped next() sent its request again");
}

/// **`Watch` and `Pages` are `futures_core::Stream`s that answer what `next()` does** (A-7): the same pages through `poll_next`.
#[tokio::test]
async fn a_stream_is_a_futures_stream() {
    use futures_core::Stream;
    let s = stub(|n, _| match n {
        0 => resource(json!({"items": [1], "next": "bentrix://p2"})),
        1 => resource(json!({"items": [2]})),
        _ => Reply::Never,
    })
    .await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let mut pages = client.read_pages("bentrix://p1", json!({}));
    let first = bounded("the first page", poll_fn(|cx| Pin::new(&mut pages).poll_next(cx))).await.unwrap().unwrap();
    let second = bounded("the second page", poll_fn(|cx| Pin::new(&mut pages).poll_next(cx))).await.unwrap().unwrap();
    assert_eq!((first["items"][0].clone(), second["items"][0].clone()), (json!(1), json!(2)));
    assert!(bounded("the end", poll_fn(|cx| Pin::new(&mut pages).poll_next(cx))).await.is_none(), "the last page ends the stream");
    assert_eq!(s.count(), 2);
}

/// **A wait is an `Option<Duration>`, and both clients send it as the milliseconds the server waits** (S2): `Some(25 s)` is `timeout_ms: 25000` and `None` is the default thirty seconds. **A wait of
/// zero is refused in words, and nothing is sent**: the stream is read forever, so a wait that returned at once would ask the server again at once without end.
///
/// Mutations (2026-12-05), each red: `as_millis` replaced by `as_secs` in either client; `None` sent as zero; a zero wait sent on (it was thirty seconds before, and is the opposite of what Rust reads).
#[tokio::test]
async fn a_wait_is_an_option_of_a_duration_and_goes_as_milliseconds_through_both_clients() {
    let s = stub(|_, _| structured(json!({"items": [1], "next": "c1"}))).await;
    let url = s.url.clone();
    for wait in [Some(Duration::from_secs(25)), None] {
        let client = aio::Client::new(url.clone(), "tok");
        assert_eq!(bounded("the wait", client.watch("bentrix://x", json!({}), None, wait).next()).await, Some(Ok(json!(1))));
        let url = url.clone();
        let blocking = tokio::task::spawn_blocking(move || bentrix::Client::new(url, "tok").watch("bentrix://x", json!({}), None, wait).next()).await.unwrap();
        assert_eq!(blocking, Some(Ok(json!(1))));
    }
    let asked: Vec<Value> = s.requests().iter().filter(|r| r.body["params"]["name"] == "wait_for").map(|r| r.body["params"]["arguments"]["timeout_ms"].clone()).collect();
    assert_eq!(asked, [json!(25000), json!(25000), json!(30000), json!(30000)], "the waits that were sent");

    // A zero wait: the first item is the refusal, in words, from either client, and the server was asked nothing more.
    let before = s.count();
    let mut w = aio::Client::new(url.clone(), "tok").watch("bentrix://x", json!({}), None, Some(Duration::ZERO));
    let said = bounded("the refusal", w.next()).await;
    assert!(matches!(&said, Some(Err(Error::Other(m))) if m.contains("zero")), "a zero wait was not refused in words: {said:?}");
    assert!(bounded("the end", w.next()).await.is_none(), "the stream went on after the refusal");
    let url2 = url.clone();
    let blocking = tokio::task::spawn_blocking(move || bentrix::Client::new(url2, "tok").watch("bentrix://x", json!({}), None, Some(Duration::ZERO)).next()).await.unwrap();
    assert!(matches!(&blocking, Some(Err(Error::Other(m))) if m.contains("zero")), "{blocking:?}");
    assert_eq!(s.count(), before, "a refused wait asked the server");
}

/// **Both clients write the same request** (A-2): one call through the blocking client and one through the asynchronous one, each a fresh client against the same stub - the bytes the stub read are
/// identical, header for header.
///
/// Mutation: a header added to the asynchronous client only - red.
#[tokio::test]
async fn the_blocking_and_the_asynchronous_client_write_the_same_request() {
    let s = stub(|_, _| structured(json!({"ok": true}))).await;
    let url = s.url.clone();
    let blocking = tokio::task::spawn_blocking(move || bentrix::Client::new(url, "tok").call("get_state", json!({"x": 1, "y": null}))).await.unwrap();
    assert_eq!(blocking.unwrap(), json!({"ok": true}));
    let got = aio::Client::new(s.url.clone(), "tok").call("get_state", json!({"x": 1, "y": null})).await.unwrap();
    assert_eq!(got, json!({"ok": true}));
    let seen = s.requests();
    assert_eq!(seen.len(), 2);
    assert_eq!(String::from_utf8_lossy(&seen[0].raw), String::from_utf8_lossy(&seen[1].raw), "the two clients wrote different requests");
}

/// **At most `MAX_IN_FLIGHT` requests of one client are in flight** (the review's 10.5): twenty calls started together, the stub holds each 150 ms, and it never sees more than eight at once - and does see
/// more than one, so the limit is not a serialising lock.
///
/// Mutation: the semaphore removed - red (peak 20); the semaphore at one permit - red (peak 1).
#[tokio::test]
async fn a_client_has_at_most_eight_requests_in_flight() {
    let s = stub(|_, _| Reply::After(Duration::from_millis(150), json!({"structuredContent": {"ok": true}}))).await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let c = client.clone();
        tasks.push(tokio::spawn(async move { c.call("get_state", Value::Null).await }));
    }
    for t in tasks {
        assert!(t.await.unwrap().is_ok());
    }
    let peak = s.peak.load(Ordering::SeqCst);
    assert_eq!(aio::MAX_IN_FLIGHT, 8);
    assert!(peak <= aio::MAX_IN_FLIGHT, "{peak} requests were in flight at once");
    assert!(peak >= 2, "the calls ran one at a time");
    assert_eq!(s.in_flight.load(Ordering::SeqCst), 0);
}

/// **One bench carries its acts in the order they were called** (the review's 10.5): a buy and a sell started together on one bench reach the engine buy first, and the bench's book reads between.
///
/// Mutation: the turn lock removed from `buy` - red when the sell's mount read overtakes it.
#[tokio::test]
async fn a_bench_carries_its_acts_in_the_order_they_were_called() {
    let s = stub(|_, body| match body["params"]["name"].as_str() {
        Some("order_market") => Reply::After(Duration::from_millis(120), json!({"structuredContent": {"ok": true, "outcome": "filled"}})),
        // A bench reads its own state through the `resource_read` tool.
        _ => structured(json!({"engine": "mounted", "markets": ["XAUUSD"]})),
    })
    .await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let bench = aio::Bench::new(&client, "bentrix://bench/1", None, false);
    let (a, b) = tokio::join!(bench.buy(0.1), bench.sell(0.2));
    assert!(a.unwrap().ok && b.unwrap().ok);
    let orders: Vec<String> = s.requests().iter().filter(|r| r.body["params"]["name"] == "order_market").map(|r| r.body["params"]["arguments"]["side"].as_str().unwrap_or_default().to_owned()).collect();
    assert_eq!(orders, ["buy", "sell"], "the acts ran out of order");
    // The sell did not start before the buy was answered: no two order calls overlapped.
    assert!(s.peak.load(Ordering::SeqCst) <= 1, "two acts of one bench were on the wire at once");
}

/// **A job waits through the wire's own states** (A-3): running twice, then completed - the result is the job's, and a failed job raises `JobFailed`.
#[tokio::test]
async fn a_job_waits_until_it_completes_and_raises_its_failure() {
    let s = stub(|n, body| match (body["params"]["name"].as_str(), n) {
        (Some("start_job"), _) => structured(json!({"job": "j1"})),
        (_, 1 | 2) => structured(json!({"status": "running"})),
        _ => structured(json!({"status": "completed", "result": {"answer": 42}})),
    })
    .await;
    let client = aio::Client::new(s.url.clone(), "tok");
    let job = client.call_job("start_job", Value::Null).await.unwrap();
    assert_eq!(job.handle.as_deref(), Some("j1"));
    assert_eq!(job.wait(Some(Duration::from_secs(5)), Duration::from_millis(10)).await.unwrap(), json!({"answer": 42}));

    let failing = stub(|_, body| match body["params"]["name"].as_str() {
        Some("start_job") => structured(json!({"job": "j2"})),
        _ => structured(json!({"status": "failed", "message": "no data"})),
    })
    .await;
    let client = aio::Client::new(failing.url.clone(), "tok");
    let job = client.call_job("start_job", Value::Null).await.unwrap();
    assert!(matches!(job.wait(None, Duration::from_millis(10)).await, Err(Error::JobFailed(m)) if m.contains("no data")));
}

/// **A server on another major line of the catalogue is refused, and one on the same major is not** (A-3): `verify_catalogue` asks `agent_whoami` and the wire's own check decides.
///
/// Mutation: the check removed from `verify_catalogue` - red (the other major is accepted).
#[tokio::test]
async fn a_server_on_another_catalogue_major_is_refused() {
    let same = stub(|_, _| structured(json!({"catalogue_version": bentrix::CATALOGUE_VERSION}))).await;
    assert_eq!(aio::Client::new(same.url.clone(), "tok").verify_catalogue().await.unwrap(), bentrix::CATALOGUE_VERSION);
    let other = stub(|_, _| structured(json!({"catalogue_version": "999.0.0"}))).await;
    let got = aio::Client::new(other.url.clone(), "tok").verify_catalogue().await;
    assert!(matches!(got, Err(Error::IncompatibleCatalogue(_))), "{got:?}");
}

/// **Every future and every handle is `Send`, and a client and a bench are shareable** (A-7): what a multi-threaded runtime needs to spawn them - a compile-time assertion, so a `Rc` or a
/// `MutexGuard` held across an `.await` stops the build.
#[tokio::test]
async fn the_futures_and_the_handles_are_send() {
    assert_send_sync_clone::<aio::Client>();
    assert_send_sync::<aio::Bench>();
    assert_send_sync::<aio::Job>();
    fn is_send<T: Send>() {}
    is_send::<aio::Watch>();
    is_send::<aio::Pages>();
    let s = stub(|_, _| structured(json!({"ok": true, "engine": "x", "markets": ["XAUUSD"]}))).await;
    let client = aio::Client::new(s.url.clone(), "tok");
    assert_send(&client.call("get_state", Value::Null));
    assert_send(&client.call_job("x", Value::Null));
    assert_send(&client.verify_catalogue());
    let bench = aio::Bench::new(&client, "bentrix://bench/1", None, false);
    assert_send(&bench.buy(0.1));
    assert_send(&bench.positions());
    assert_send(&bench.step());
    let mut w = client.watch("bentrix://x", json!({}), None, Some(std::time::Duration::from_millis(10)));
    assert_send(&w.next());
    let mut p = client.read_pages("bentrix://x", json!({}));
    assert_send(&p.next());
    // And a spawned task - the runtime's own proof.
    let c = client.clone();
    tokio::spawn(async move { c.call("get_state", Value::Null).await }).await.unwrap().unwrap();
}
