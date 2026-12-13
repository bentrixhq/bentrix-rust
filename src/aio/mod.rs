//! **The asynchronous client** (feature `async`, the review's 10.5): the second transport under the one wire (`wire.rs`) - tokio's sockets and timers where the blocking client has `std::net`
//! and `std::thread::sleep`. It decides nothing about what a request is or what an answer means: every retry, every page, every job state is the wire's, so the two cannot answer differently.
//!
//! ```no_run
//! # async fn demo() -> Result<(), bentrix::Error> {
//! use bentrix::{aio, BuyOptions};
//! let client = aio::connect().await?;
//! let bench = aio::Bench::open(&client, None, false).await?;
//! let answer = bench.buy_with(0.1, BuyOptions::new().sl(2300.0)).await?;
//! for p in bench.positions().await? {
//!     println!("{} {}", p.ticket, p.profit);
//! }
//! # let _ = answer;
//! # Ok(()) }
//! ```
//!
//! **Nothing is held between calls** (as in the blocking client): each call is its own connection, so there is no pool, no session and no background task. The module needs no runtime feature of
//! its own - the program's own tokio brings the runtime.
//!
//! **Cancellation.** Dropping a future cancels it and closes its connection. **A dropped or timed-out call is never sent again, and may have been carried out**: when the request left the socket
//! Bentrix may have run it, an order may be in the book, and the client neither knows nor guesses - read the book. A call that runs out of its allowance is [`Error::Timeout`]. The one automatic
//! resend is the blocking client's: an answer that says *busy*, which by the server's word ran nothing.
//!
//! **Streams** ([`Watch`], [`Pages`]) have an inherent `async fn next(&mut self)` and implement `futures_core::Stream`; `next()` is **cancel-safe** - a request in flight is kept in the value, so
//! dropping `next()` inside a `select!` arm loses no item and repeats none, and sends nothing a second time.
//!
//! **Sharing.** [`Client`] is `Clone + Send + Sync` (its state behind an `Arc`); [`Bench`] owns a clone and has no lifetime; every future returned here is `Send`. At most [`MAX_IN_FLIGHT`] requests of one
//! client are in flight and the next waits (Bentrix answers *busy* to a flood, and a wait here is cheaper than ten resends). One [`Bench`] carries its acts **in the order they were called**.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{wire, Error, CATALOGUE_VERSION};

#[rustfmt::skip]
#[allow(clippy::new_without_default, clippy::needless_question_mark)]
mod bench;
#[rustfmt::skip]
#[allow(clippy::new_without_default, clippy::too_many_arguments, clippy::needless_question_mark)]
mod generated;
pub use bench::*;
pub use generated::*;

/// At most this many requests of one client are in flight; the next waits.
pub const MAX_IN_FLIGHT: usize = 8;

type Boxed<T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send>>;

/// One POST over tokio's socket: `(status, content type, body)`; a call that outlasts its allowance is [`Error::Timeout`].
async fn post(url: &str, body: &str, headers: &[(&str, String)], timeout: Duration) -> Result<(u16, String, String), Error> {
    let (host, path) = wire::split_url(url)?;
    let io = |e: std::io::Error| Error::Other(format!("{url}: {e}"));
    let exchange = async {
        let mut s = TcpStream::connect(&host).await.map_err(io)?;
        s.write_all(&wire::request_bytes(&host, &path, body, headers)).await.map_err(io)?;
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.map_err(io)?;
        wire::parse_response(url, &raw)
    };
    match tokio::time::timeout(timeout, exchange).await {
        Ok(answer) => answer,
        Err(_) => Err(wire::timeout(url, timeout)),
    }
}

struct Inner {
    url: String,
    catalogue_version: String,
    token: String,
    id: AtomicU64,
    timeout: Duration,
    slots: tokio::sync::Semaphore,
}

/// **One Bentrix endpoint, asynchronously**: every capability of its catalogue under `client.<domain>()`. Cheap to clone; shares one request counter and one in-flight limit.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    pub fn new(url: impl Into<String>, token: impl Into<String>) -> Client {
        Client::made(url.into(), token.into(), Duration::from_secs(60), 0)
    }

    fn made(url: String, token: String, timeout: Duration, id: u64) -> Client {
        Client { inner: Arc::new(Inner { url, catalogue_version: CATALOGUE_VERSION.to_string(), token, id: AtomicU64::new(id), timeout, slots: tokio::sync::Semaphore::new(MAX_IN_FLIGHT) }) }
    }

    /// This client with another allowance for each call (60 s by default; a call that asks the server to wait is given that long and a margin more). A new client: set it before sharing.
    pub fn with_timeout(self, timeout: Duration) -> Client {
        let i = &self.inner;
        Client::made(i.url.clone(), i.token.clone(), timeout, i.id.load(Ordering::SeqCst))
    }

    pub fn url(&self) -> &str {
        &self.inner.url
    }

    pub fn catalogue_version(&self) -> &str {
        &self.inner.catalogue_version
    }

    /// One request, sent again while Bentrix answers busy: it ran nothing. The wait is the wire's decision; this sleeps it.
    async fn rpc_timed(&self, method: &str, params: Map<String, Value>, name: Option<&str>, timeout: Duration) -> Result<Value, Error> {
        let mut attempt = 0;
        loop {
            match self.rpc_once(method, params.clone(), name, timeout).await {
                Err((e, busy)) => match wire::retry_after(&busy, attempt) {
                    Some(wait) => {
                        attempt += 1;
                        tokio::time::sleep(wait).await;
                    }
                    None => return Err(e),
                },
                Ok(v) => return Ok(v),
            }
        }
    }

    async fn rpc_once(&self, method: &str, params: Map<String, Value>, name: Option<&str>, timeout: Duration) -> Result<Value, (Error, Option<Duration>)> {
        let i = &self.inner;
        let _slot = i.slots.acquire().await.map_err(|_| (Error::Other("the client's limit of requests in flight was closed".into()), None))?;
        let id = i.id.fetch_add(1, Ordering::SeqCst) + 1;
        let (body, headers) = wire::rpc_request(method, params, name, &i.token, id);
        let (status, ctype, text) = post(&i.url, &body, &headers, timeout.max(i.timeout)).await.map_err(|e| (e, None))?;
        wire::rpc_result(status, &ctype, &text, id)
    }

    /// A tool by its wire name, its arguments a JSON object; null arguments are left out.
    pub async fn call(&self, name: &str, args: Value) -> Result<Value, Error> {
        let mut params = Map::new();
        params.insert("name".into(), Value::from(name));
        let args = wire::plain(args);
        let wait = wire::request_timeout(Duration::ZERO, &args);
        params.insert("arguments".into(), args);
        wire::tool_value(name, &self.rpc_timed("tools/call", params, Some(name), wait).await?)
    }

    /// A long operation: a [`Job`] whether the server answered at once or with a handle.
    pub async fn call_job(&self, name: &str, args: Value) -> Result<Job, Error> {
        let raw = self.call(name, args).await?;
        Ok(match wire::job_handle(&raw) {
            Some(h) => Job { c: self.clone(), handle: Some(h), result: Value::Null },
            None => Job { c: self.clone(), handle: None, result: raw },
        })
    }

    async fn read_uri(&self, uri: &str) -> Result<Value, Error> {
        let mut params = Map::new();
        params.insert("uri".into(), Value::from(uri));
        wire::resource_json(uri, &self.rpc_timed("resources/read", params, Some(uri), Duration::ZERO).await?)
    }

    /// A resource by its URI template and variables.
    pub async fn read_resource(&self, template: &str, vars: Value) -> Result<Value, Error> {
        self.read_uri(&wire::expand_template(template, &vars)?).await
    }

    /// Every page of a cursor-paged resource: `next` is the URI of the following page.
    pub fn read_pages(&self, template: &str, vars: Value) -> Pages {
        match wire::expand_template(template, &vars) {
            Ok(uri) => Pages { c: self.clone(), next: Some(uri), failed: None, fut: None },
            Err(e) => Pages { c: self.clone(), next: None, failed: Some(e), fut: None },
        }
    }

    /// Items of a stream, forever: `wait_for` long-polls, a page is `{items, next}`.
    pub fn watch(&self, template: &str, vars: Value, after: Option<String>, timeout: Option<Duration>) -> Watch {
        let (uri, timeout_ms) = match wire::watch_wait(timeout) {
            Ok(ms) => (wire::expand_template(template, &vars), ms),
            Err(e) => (Err(e), wire::WATCH_DEFAULT_MS),
        };
        Watch { c: self.clone(), uri, cursor: after, timeout_ms, pending: Vec::new(), rewound: false, over: false, fut: None }
    }

    /// Refuse a server on another major line of the catalogue.
    pub async fn verify_catalogue(&self) -> Result<String, Error> {
        let server = self.call("agent_whoami", Value::Null).await?["catalogue_version"].as_str().unwrap_or_default().to_string();
        wire::check_catalogue(&server, &self.inner.catalogue_version)?;
        Ok(server)
    }
}

/// A long operation: [`Job::wait`] answers its result once it completes (the person may act first). Dropping a `Job` leaves the job running in Bentrix; [`Job::cancel`] ends it.
pub struct Job {
    c: Client,
    pub handle: Option<String>,
    result: Value,
}

impl Job {
    pub async fn status(&self) -> Result<Value, Error> {
        match &self.handle {
            None => Ok(json!({"status": "completed"})),
            Some(h) => self.c.call("job_get", json!({"job": h})).await,
        }
    }

    pub async fn cancel(&self) -> Result<(), Error> {
        if let Some(h) = &self.handle {
            self.c.call("job_cancel", json!({"job": h})).await?;
        }
        Ok(())
    }

    /// Poll until the job completes or fails; `None` waits as long as it takes.
    pub async fn wait(&self, timeout: Option<Duration>, poll: Duration) -> Result<Value, Error> {
        let Some(h) = &self.handle else { return Ok(self.result.clone()) };
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        loop {
            let st = self.status().await?;
            if let Some(result) = wire::job_step(h, &st)? {
                return Ok(result);
            }
            if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                return Err(wire::job_timeout(h, &st));
            }
            tokio::time::sleep(poll).await;
        }
    }
}

/// Every page of a cursor-paged resource. `next()` is cancel-safe: the page being read is kept here, so a dropped `next()` loses nothing and sends nothing again.
pub struct Pages {
    c: Client,
    next: Option<String>,
    failed: Option<Error>,
    fut: Option<Boxed<Value>>,
}

impl Pages {
    /// The next page, or `None` after the last.
    pub async fn next(&mut self) -> Option<Result<Value, Error>> {
        std::future::poll_fn(|cx| self.poll_page(cx)).await
    }

    fn poll_page(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Value, Error>>> {
        if let Some(e) = self.failed.take() {
            return Poll::Ready(Some(Err(e)));
        }
        if self.fut.is_none() {
            let Some(uri) = self.next.clone().filter(|u| !u.is_empty()) else { return Poll::Ready(None) };
            let c = self.c.clone();
            self.fut = Some(Box::pin(async move { c.read_uri(&uri).await }));
        }
        let Some(fut) = self.fut.as_mut() else { return Poll::Ready(None) };
        match fut.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(read) => {
                self.fut = None;
                match read {
                    Ok(page) => {
                        self.next = page["next"].as_str().map(str::to_string);
                        Poll::Ready(Some(Ok(page)))
                    }
                    Err(e) => {
                        self.next = None;
                        Poll::Ready(Some(Err(e)))
                    }
                }
            }
        }
    }
}

impl futures_core::Stream for Pages {
    type Item = Result<Value, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_page(cx)
    }
}

/// The items of a stream, forever. `next()` is cancel-safe: the `wait_for` in flight is kept here, so a `next()` dropped inside a `select!` arm loses no item, repeats none, and sends nothing a
/// second time; the cursor moves only when a page has arrived whole.
pub struct Watch {
    c: Client,
    uri: Result<String, Error>,
    cursor: Option<String>,
    timeout_ms: u64,
    pending: Vec<Value>,
    /// Said once the pending items are handed: the stream's clock went back.
    rewound: bool,
    /// Ended (a rewind said, or an error that is not passing): nothing more is read.
    over: bool,
    fut: Option<Boxed<Value>>,
}

impl Watch {
    /// The next item. A call answered `busy` or `expired` is asked again rather than ending the stream; a page saying `rewound` ends it with [`Error::Rewound`] after the items before it,
    /// carrying the cursor to read on from. After an error the stream is over.
    pub async fn next(&mut self) -> Option<Result<Value, Error>> {
        std::future::poll_fn(|cx| self.poll_item(cx)).await
    }

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Value, Error>>> {
        loop {
            if self.over {
                return Poll::Ready(None);
            }
            if let Some(item) = self.pending.pop() {
                return Poll::Ready(Some(Ok(item)));
            }
            let uri = match &self.uri {
                Ok(u) => u.clone(),
                Err(e) => {
                    self.over = true;
                    return Poll::Ready(Some(Err(e.clone())));
                }
            };
            if self.rewound {
                self.over = true;
                return Poll::Ready(Some(Err(Error::Rewound { uri, cursor: self.cursor.clone() })));
            }
            if self.fut.is_none() {
                let (c, after, timeout_ms) = (self.c.clone(), self.cursor.clone(), self.timeout_ms);
                self.fut = Some(Box::pin(async move {
                    let mut tries = 0;
                    loop {
                        match c.call("wait_for", json!({"uri": uri, "timeout_ms": timeout_ms, "after": after})).await {
                            Ok(page) => return Ok(page),
                            Err(e) => match wire::passing_pause(&e, tries) {
                                Some(pause) => {
                                    tries += 1;
                                    tokio::time::sleep(pause).await;
                                }
                                None => return Err(e),
                            },
                        }
                    }
                }));
            }
            let Some(fut) = self.fut.as_mut() else { return Poll::Ready(None) };
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(read) => {
                    self.fut = None;
                    match read {
                        Ok(page) => (self.pending, self.cursor, self.rewound) = wire::watch_page(&page, &self.cursor),
                        Err(e) => {
                            self.over = true;
                            return Poll::Ready(Some(Err(e)));
                        }
                    }
                }
            }
        }
    }
}

impl futures_core::Stream for Watch {
    type Item = Result<Value, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_item(cx)
    }
}

/// Present the secret to `url/pair` and answer the token. The secret travels in this one body.
pub async fn pair(url: &str, secret: &str, name: &str) -> Result<String, Error> {
    let (status, _, text) = post(&format!("{}/pair", url.trim_end_matches('/')), &wire::pairing_body(secret, name), &[("Content-Type", "application/json".to_string())], Duration::from_secs(60)).await?;
    wire::pairing_token(status, &text)
}

/// Find the running application, pair under [`crate::default_name`] and connect. The two small files it reads are read inline.
pub async fn connect() -> Result<Client, Error> {
    connect_in(&crate::current_agents_dir(), None).await
}

/// [`connect`], paired under `name`.
pub async fn connect_as(name: &str) -> Result<Client, Error> {
    connect_in(&crate::current_agents_dir(), Some(name)).await
}

/// [`connect`] through a given agents folder.
pub async fn connect_in(folder: &std::path::Path, name: Option<&str>) -> Result<Client, Error> {
    let url = crate::read_endpoint(folder)?;
    let secret = crate::read_secret(folder)?;
    let token = pair(&url, &secret, &name.map(str::to_string).unwrap_or_else(crate::default_name)).await?;
    Ok(Client::new(url, token))
}
