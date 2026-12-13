//! **Bentrix's MCP client for Rust**:
//! every capability of a running Bentrix over its Model Context Protocol endpoint. This file is the
//! hand-written half — the connection and everything that does not change when a capability is added;
//! `generated.rs` is the rest, from the capability catalogue (`bentrix-capabilities` `rssdk`).
//!
//! It speaks MCP revision 2026-07-28 over Streamable HTTP: every request is its own POST carrying the
//! protocol version, the client's identity and its (empty) capabilities in `_meta` — the same wire as
//! the Python client's `_runtime.py` and the JavaScript client's `client.js`, field for field. The
//! endpoint is always `http://127.0.0.1:<port>` (the endpoint file refuses anything else), and the
//! server answers one request per connection and closes it, so HTTP here is `std::net` and a few
//! lines: no TLS, no async runtime, `serde_json` the one dependency.
//!
//! ```no_run
//! let b = bentrix::connect()?;
//! let state = b.workspace().get_state(bentrix::WorkspaceGetStateArgs::new())?;
//! let bench = state["laboratories"][0]["benches"][0]["uri"].as_str().unwrap_or_default().to_string();
//! let made = b.strategy().env_make(bentrix::StrategyEnvMakeArgs::new(bench).window(8))?;
//! # Ok::<(), bentrix::Error>(())
//! ```

#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use std::time::Instant;

use serde_json::{json, Map, Value};

mod wire;
#[rustfmt::skip]
#[allow(clippy::new_without_default, clippy::too_many_arguments)]
mod generated;
#[rustfmt::skip]
#[allow(clippy::new_without_default)]
mod bench;
#[rustfmt::skip]
pub mod records;
/// **The asynchronous client** (feature `async`): `Client`, `Job`, `Pages`, `Watch`, `Bench` and the generated tools over tokio, on the same `wire`.
#[cfg(feature = "async")]
pub mod aio;
pub mod forecast;
pub mod output;
/// **A scenario from code** (generated from the registry of scenario components): a generated market's recipe built
/// part by part, its text, and `scenario_validate` / `scenario_create` through a door.
#[rustfmt::skip]
pub mod scenario;
pub use generated::*;
pub use bench::*;
pub use records::*;

pub const PROTOCOL_VERSION: &str = "2026-07-28";
pub const CLIENT_NAME: &str = "bentrix-rust-sdk";
pub const CLIENT_VERSION: &str = "0.1.0";
pub const ENDPOINT_FILE: &str = "endpoint.json";
/// A call that asks the server to wait is given that long and this much more (found 2026-11-02:
/// `wait_for` beyond the client's own timeout ended in the client before the server could answer).
pub const LONG_POLL_MARGIN: Duration = Duration::from_secs(15);
pub const SECRET_FILE: &str = "local.secret";

/// **Busy, try again**: the JSON-RPC code Bentrix answers when it refused a request BEFORE doing
/// anything with it — one program's 20 calls a second spent, too many connections or streams, a task
/// it could not read in time. Nothing ran, so the same request is sent again after the wait the answer
/// names (`retryAfterMs`, a second when none), at most [`BUSY_RETRIES`] times and each wait at most
/// [`BUSY_WAIT_MAX`]; then the refusal is returned. An order is never sent twice by this.
pub const BUSY: i64 = -40001;
pub const BUSY_RETRIES: u32 = 10;
pub const BUSY_WAIT_MAX: Duration = Duration::from_secs(5);

/// Why a call failed, in Bentrix's own words where it gave them. **The enum grows without a break** (`#[non_exhaustive]`: a `match` names its own and ends with `_`).
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// A JSON-RPC error: the request itself was refused.
    Rpc { code: i64, message: String },
    /// A tool ran and answered `isError`: the product's own sentence, verbatim; `machine` is the
    /// server's word for the kind (`busy`, `expired`, `insufficient_scope`...) when it gave one.
    Tool { tool: String, message: String, machine: Option<String> },
    /// **A stream's clock went back behind its cursor** (a laboratory's rewind): what came after it
    /// will come again. [`Watch`] ends with this rather than handing those items twice as if new;
    /// `cursor` is where to read on from.
    Rewound { uri: String, cursor: Option<String> },
    /// **A call ran out of time** (the client's timeout, or a job's allowance). The request may have left the socket, so **it may have been carried out**: an order may be in
    /// the book. The client neither knows nor guesses, and never sends it again - read the book before sending an order again.
    Timeout(String),
    NotRunning(String),
    PairingRefused(String),
    IncompatibleCatalogue(String),
    JobFailed(String),
    /// The connection, or anything else.
    Other(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Rpc { code, message } => write!(f, "[{code}] {message}"),
            Error::Tool { tool, message, .. } => write!(f, "{tool}: {message}"),
            Error::Rewound { uri, cursor } => write!(f, "{uri}: the workbench's clock went back; read on from {}", cursor.as_deref().unwrap_or("the present")),
            Error::Timeout(m) | Error::NotRunning(m) | Error::PairingRefused(m) | Error::IncompatibleCatalogue(m) | Error::JobFailed(m) | Error::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

/// One POST: `(status, content type, body)`. The server closes the connection after its answer, so
/// the body is everything to the close (the wire cuts it at a `Content-Length`, reassembles a chunked one).
fn post(url: &str, body: &str, headers: &[(&str, String)], timeout: Duration) -> Result<(u16, String, String), Error> {
    let (host, path) = wire::split_url(url)?;
    let io = |e: std::io::Error| Error::Other(format!("{url}: {e}"));
    let mut s = TcpStream::connect(&host).map_err(io)?;
    s.set_read_timeout(Some(timeout)).map_err(io)?;
    s.write_all(&wire::request_bytes(&host, &path, body, headers)).map_err(io)?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).map_err(|e| match e.kind() {
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => wire::timeout(url, timeout),
        _ => io(e),
    })?;
    wire::parse_response(url, &raw)
}

/// **One Bentrix endpoint**: every capability of its catalogue under `b.<domain>()`. **Cheap to clone**: a clone is the same endpoint under the same token, and its requests
/// are numbered from the one counter, so a clone given to a workbench object or to a thread's own does not repeat an id.
#[derive(Clone)]
pub struct Client {
    pub url: String,
    pub catalogue_version: String,
    token: String,
    id: std::sync::Arc<AtomicU64>,
    timeout: Duration,
}

impl Client {
    /// This client with another allowance for each call (60 s by default; a call that asks the server to wait is given that long and a margin more).
    pub fn with_timeout(mut self, timeout: Duration) -> Client {
        self.timeout = timeout;
        self
    }

    pub fn new(url: impl Into<String>, token: impl Into<String>) -> Client {
        Client { url: url.into(), catalogue_version: CATALOGUE_VERSION.to_string(), token: token.into(), id: std::sync::Arc::new(AtomicU64::new(0)), timeout: Duration::from_secs(60) }
    }

    fn rpc(&self, method: &str, params: Map<String, Value>, name: Option<&str>) -> Result<Value, Error> {
        self.rpc_timed(method, params, name, self.timeout)
    }

    /// One request, sent again while Bentrix answers busy ([`BUSY`]): it ran nothing. The wait is the wire's decision; this sleeps it.
    fn rpc_timed(&self, method: &str, params: Map<String, Value>, name: Option<&str>, timeout: Duration) -> Result<Value, Error> {
        let mut attempt = 0;
        loop {
            match self.rpc_once(method, params.clone(), name, timeout) {
                Err((e, busy)) => match wire::retry_after(&busy, attempt) {
                    Some(wait) => {
                        attempt += 1;
                        std::thread::sleep(wait);
                    }
                    None => return Err(e),
                },
                Ok(v) => return Ok(v),
            }
        }
    }

    /// One request; a refusal carries the wait it names when it is busy.
    fn rpc_once(&self, method: &str, params: Map<String, Value>, name: Option<&str>, timeout: Duration) -> Result<Value, (Error, Option<Duration>)> {
        let id = self.id.fetch_add(1, Ordering::SeqCst) + 1;
        let (body, headers) = wire::rpc_request(method, params, name, &self.token, id);
        let (status, ctype, text) = post(&self.url, &body, &headers, timeout.max(self.timeout)).map_err(|e| (e, None))?;
        wire::rpc_result(status, &ctype, &text, id)
    }

    /// A tool by its wire name, its arguments a JSON object; null arguments are left out.
    pub fn call(&self, name: &str, args: Value) -> Result<Value, Error> {
        let mut params = Map::new();
        params.insert("name".into(), Value::from(name));
        let args = wire::plain(args);
        let wait = wire::request_timeout(Duration::ZERO, &args);
        params.insert("arguments".into(), args);
        wire::tool_value(name, &self.rpc_timed("tools/call", params, Some(name), wait)?)
    }

    /// A long operation: a [`Job`] whether the server answered at once or with a handle.
    pub fn call_job(&self, name: &str, args: Value) -> Result<Job<'_>, Error> {
        let raw = self.call(name, args)?;
        Ok(match wire::job_handle(&raw) {
            Some(h) => Job { c: self, handle: Some(h), result: Value::Null },
            None => Job { c: self, handle: None, result: raw },
        })
    }

    fn read_uri(&self, uri: &str) -> Result<Value, Error> {
        let mut params = Map::new();
        params.insert("uri".into(), Value::from(uri));
        wire::resource_json(uri, &self.rpc("resources/read", params, Some(uri))?)
    }

    /// A resource by its URI template and variables.
    pub fn read_resource(&self, template: &str, vars: Value) -> Result<Value, Error> {
        self.read_uri(&wire::expand_template(template, &vars)?)
    }

    /// Every page of a cursor-paged resource, lazily: `next` is the URI of the following page.
    pub fn read_pages(&self, template: &str, vars: Value) -> Pages<'_> {
        match wire::expand_template(template, &vars) {
            Ok(uri) => Pages { c: self, next: Some(uri), failed: None },
            Err(e) => Pages { c: self, next: None, failed: Some(e) },
        }
    }

    /// Items of a stream, forever, lazily: `wait_for` long-polls, a page is `{items, next}`.
    pub fn watch(&self, template: &str, vars: Value, after: Option<String>, timeout: Option<Duration>) -> Watch<'_> {
        let (uri, timeout_ms) = match wire::watch_wait(timeout) {
            Ok(ms) => (wire::expand_template(template, &vars), ms),
            Err(e) => (Err(e), wire::WATCH_DEFAULT_MS),
        };
        Watch { c: self, uri, cursor: after, timeout_ms, pending: Vec::new(), rewound: false, over: false }
    }

    /// Refuse a server on another major line of the catalogue.
    pub fn verify_catalogue(&self) -> Result<String, Error> {
        let server = self.call("agent_whoami", Value::Null)?["catalogue_version"].as_str().unwrap_or_default().to_string();
        wire::check_catalogue(&server, &self.catalogue_version)?;
        Ok(server)
    }
}

/// A long operation: [`Job::wait`] answers its result once it completes (the person may act first).
pub struct Job<'a> {
    c: &'a Client,
    pub handle: Option<String>,
    result: Value,
}

impl Job<'_> {
    pub fn status(&self) -> Result<Value, Error> {
        match &self.handle {
            None => Ok(json!({"status": "completed"})),
            Some(h) => self.c.call("job_get", json!({"job": h})),
        }
    }

    pub fn cancel(&self) -> Result<(), Error> {
        if let Some(h) = &self.handle {
            self.c.call("job_cancel", json!({"job": h}))?;
        }
        Ok(())
    }

    /// Poll until the job completes or fails; `None` waits as long as it takes.
    pub fn wait(&self, timeout: Option<Duration>, poll: Duration) -> Result<Value, Error> {
        let Some(h) = &self.handle else { return Ok(self.result.clone()) };
        let deadline = timeout.map(|t| Instant::now() + t);
        loop {
            let st = self.status()?;
            if let Some(result) = wire::job_step(h, &st)? {
                return Ok(result);
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return Err(wire::job_timeout(h, &st));
            }
            std::thread::sleep(poll);
        }
    }
}

/// Every page of a cursor-paged resource.
pub struct Pages<'a> {
    c: &'a Client,
    next: Option<String>,
    failed: Option<Error>,
}

impl Iterator for Pages<'_> {
    type Item = Result<Value, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(e) = self.failed.take() {
            return Some(Err(e));
        }
        let uri = self.next.take().filter(|u| !u.is_empty())?;
        Some(self.c.read_uri(&uri).inspect(|page| self.next = page["next"].as_str().map(str::to_string)))
    }
}

/// The items of a stream, forever.
pub struct Watch<'a> {
    c: &'a Client,
    uri: Result<String, Error>,
    cursor: Option<String>,
    timeout_ms: u64,
    pending: Vec<Value>,
    /// Said once the pending items are handed: the stream's clock went back.
    rewound: bool,
    /// Ended (a rewind said, or an error that is not passing): nothing more is read.
    over: bool,
}

impl Iterator for Watch<'_> {
    type Item = Result<Value, Error>;

    /// The next item. A call answered `busy` or `expired` is asked again (five times, half a second
    /// apart) rather than ending the stream; a page saying `rewound` ends it with
    /// [`Error::Rewound`] after the items before it, carrying the cursor to read on from (the strict
    /// audit of 2026-11-04, S3/S4). After an error the iterator is over.
    fn next(&mut self) -> Option<Self::Item> {
        if self.over {
            return None;
        }
        let uri = match &self.uri {
            Ok(u) => u.clone(),
            Err(e) => {
                self.over = true;
                return Some(Err(e.clone()));
            }
        };
        while self.pending.is_empty() {
            if self.rewound {
                self.over = true;
                return Some(Err(Error::Rewound { uri, cursor: self.cursor.clone() }));
            }
            let mut tries = 0;
            let page = loop {
                match self.c.call("wait_for", json!({"uri": uri, "timeout_ms": self.timeout_ms, "after": self.cursor})) {
                    Ok(p) => break p,
                    Err(e) => match wire::passing_pause(&e, tries) {
                        Some(pause) => {
                            tries += 1;
                            std::thread::sleep(pause);
                        }
                        None => {
                            self.over = true;
                            return Some(Err(e));
                        }
                    },
                }
            };
            (self.pending, self.cursor, self.rewound) = wire::watch_page(&page, &self.cursor);
        }
        self.pending.pop().map(Ok)
    }
}

/// The folder Bentrix writes its endpoint and secret into — `user_dir(Data, "agents")`, as the
/// application has it.
pub fn agents_dir() -> PathBuf {
    if let Some(lad) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
        return PathBuf::from(lad).join("BENTRIX").join("agents");
    }
    match std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        Some(home) => PathBuf::from(home).join(".local").join("share").join("bentrix").join("agents"),
        None => PathBuf::from("bentrix-agents"),
    }
}

/// The pointer's file name in the well-known folder (`bentrix-mcp`'s `wire::endpoint::POINTER_FILE`).
pub const POINTER_FILE: &str = "agents-folder.json";

/// **The agents folder of the running application**: the folder its pointer names (a signed-in Bentrix keeps its endpoint
/// and secret in the account's own folder, and says so at the well-known place), else the well-known
/// folder [`agents_dir`] as it always was.
pub fn current_agents_dir() -> PathBuf {
    let well_known = agents_dir();
    pointed_to(&well_known).unwrap_or(well_known)
}

/// The folder the pointer in `well_known` names, only while the process it names lives and the folder holds an endpoint
/// file; `None` for no pointer, one that does not read, a dead process or a folder with no endpoint.
pub fn pointed_to(well_known: &Path) -> Option<PathBuf> {
    let doc: Value = serde_json::from_str(&std::fs::read_to_string(well_known.join(POINTER_FILE)).ok()?).ok()?;
    let folder = PathBuf::from(doc["folder"].as_str().filter(|f| !f.is_empty())?);
    if !alive(doc["pid"].as_i64()?) || !folder.join(ENDPOINT_FILE).is_file() {
        return None;
    }
    Some(folder)
}

#[cfg(unix)]
fn alive(pid: i64) -> bool {
    // /proc where there is one; elsewhere the request itself says a stale endpoint is refused.
    let proc = Path::new("/proc");
    !proc.exists() || proc.join(pid.to_string()).exists()
}

#[cfg(not(unix))]
fn alive(_pid: i64) -> bool {
    true
}

/// The running application's URL, from its endpoint file.
pub fn read_endpoint(folder: &Path) -> Result<String, Error> {
    let file = folder.join(ENDPOINT_FILE);
    let doc: Value = std::fs::read_to_string(&file)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .ok_or_else(|| Error::NotRunning(format!("Bentrix is not running: there is no readable {ENDPOINT_FILE} in {}", folder.display())))?;
    let (Some(url), Some(pid)) = (doc["url"].as_str().filter(|u| u.starts_with("http://127.0.0.1:")), doc["pid"].as_i64()) else {
        return Err(Error::NotRunning(format!("Bentrix is not running: {} is not an endpoint file", file.display())));
    };
    if !alive(pid) {
        return Err(Error::NotRunning(format!("Bentrix is not running: {} is stale (process {pid} has ended)", file.display())));
    }
    Ok(url.to_string())
}

/// The secret Bentrix wrote at its start.
pub fn read_secret(folder: &Path) -> Result<String, Error> {
    let secret = std::fs::read_to_string(folder.join(SECRET_FILE)).map_err(|_| Error::PairingRefused(format!("there is no readable {SECRET_FILE} in {}: Bentrix writes it at every start", folder.display())))?;
    let secret = secret.trim().to_string();
    if secret.is_empty() {
        return Err(Error::PairingRefused(format!("{SECRET_FILE} is empty")));
    }
    Ok(secret)
}

/// The name this process pairs under: `BENTRIX_AGENT_NAME`, else the program's name.
pub fn default_name() -> String {
    if let Some(n) = std::env::var("BENTRIX_AGENT_NAME").ok().map(|n| n.trim().to_string()).filter(|n| !n.is_empty()) {
        return n;
    }
    match std::env::current_exe().ok().and_then(|p| p.file_stem().map(|s| s.to_string_lossy().to_string())) {
        Some(p) => format!("{CLIENT_NAME} ({p})"),
        None => CLIENT_NAME.to_string(),
    }
}

/// Present the secret to `url/pair` and answer the token. The secret travels in this one body.
pub fn pair(url: &str, secret: &str, name: &str) -> Result<String, Error> {
    let (status, _, text) = post(&format!("{}/pair", url.trim_end_matches('/')), &wire::pairing_body(secret, name), &[("Content-Type", "application/json".to_string())], Duration::from_secs(60))?;
    wire::pairing_token(status, &text)
}

/// Find the running application, pair under [`default_name`] and connect.
pub fn connect() -> Result<Client, Error> {
    connect_in(&current_agents_dir(), None)
}

/// [`connect`], paired under `name`.
pub fn connect_as(name: &str) -> Result<Client, Error> {
    connect_in(&current_agents_dir(), Some(name))
}

/// **The key to present, if there is one**: `key` if it is not blank, else `BENTRIX_AGENT_KEY`. A key made on this computer is the bearer itself: nothing is paired and
/// `local.secret` is not read.
pub fn key_of(key: Option<&str>) -> Option<String> {
    key.map(str::trim).filter(|k| !k.is_empty()).map(str::to_string).or_else(|| std::env::var("BENTRIX_AGENT_KEY").ok().map(|k| k.trim().to_string()).filter(|k| !k.is_empty()))
}

/// Whether a key is for an agent on another computer (`bxr_...`): the `bentrix-sdk` crate carries it over a sealed link (`bentrix_sdk::connect_with_key`); this client is std only and
/// never presents it as a bearer.
pub fn is_remote_key(key: &str) -> bool {
    key.trim().starts_with("bxr_")
}

fn refuse_remote_key() -> Error {
    Error::Other("a key for another computer (bxr_...) is carried over a sealed link by the bentrix-sdk crate: use bentrix_sdk::connect_with_key".to_owned())
}

/// [`connect`] presenting a key made on this computer (`key`, else `BENTRIX_AGENT_KEY`; none is a pairing). A key for another computer is refused in words: see [`is_remote_key`].
pub fn connect_with_key(key: Option<&str>) -> Result<Client, Error> {
    if key_of(key).is_some_and(|k| is_remote_key(&k)) {
        return Err(refuse_remote_key());
    }
    let folder = current_agents_dir();
    let url = read_endpoint(&folder)?;
    match key_of(key) {
        Some(k) => Ok(Client::new(url, k)),
        None => connect_in(&folder, None),
    }
}

/// [`connect`] through a given agents folder. With `BENTRIX_AGENT_KEY` set the key is the bearer and nothing is paired.
pub fn connect_in(folder: &Path, name: Option<&str>) -> Result<Client, Error> {
    let url = read_endpoint(folder)?;
    if let Some(key) = key_of(None) {
        if is_remote_key(&key) {
            return Err(refuse_remote_key());
        }
        return Ok(Client::new(url, key));
    }
    let token = pair(&url, &read_secret(folder)?, &name.map(str::to_string).unwrap_or_else(default_name))?;
    Ok(Client::new(url, token))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **A key is the bearer and pairs with nothing**: `key_of` takes the given key before the environment's and treats a blank one as none.
    ///
    /// Mutation (2026-12-06), red: the environment read before the given key.
    #[test]
    fn a_given_key_wins_over_the_environment_and_a_blank_one_is_none() {
        // The test owns this variable for its length: nothing else in this crate reads it.
        std::env::set_var("BENTRIX_AGENT_KEY", "bxk_env");
        assert_eq!(key_of(Some("bxk_given")).as_deref(), Some("bxk_given"));
        assert_eq!(key_of(None).as_deref(), Some("bxk_env"));
        assert_eq!(key_of(Some("   ")).as_deref(), Some("bxk_env"), "a blank key falls to the environment");
        std::env::set_var("BENTRIX_AGENT_KEY", "  ");
        assert_eq!(key_of(None), None);
        std::env::remove_var("BENTRIX_AGENT_KEY");
        assert_eq!(key_of(Some("")), None);
    }

    /// **A key for another computer is never presented as a bearer**: this client is std only, so `connect_with_key` refuses a `bxr_` key in words naming the crate that carries it
    /// (`bentrix-sdk`), and a key of the other kind is told apart by its beginning.
    ///
    /// Mutation (2026-12-06), red: the refusal removed - the key is then read as a bearer of a Bentrix that may not be running.
    #[test]
    fn a_key_for_another_computer_is_refused_here_in_words_naming_the_crate_that_carries_it() {
        let key = format!("bxr_{}", "A".repeat(135));
        let why = connect_with_key(Some(&key)).err().expect("a key for another computer was taken as a bearer").to_string();
        assert!(why.contains("bentrix-sdk"), "{why}");
        assert!(is_remote_key(&key) && is_remote_key(&format!("  {key}")) && !is_remote_key("bxk_7_x") && !is_remote_key(""));
    }

    #[test]
    fn a_template_is_expanded_and_an_absent_optional_left_out() {
        let v = json!({"home": "lab", "owner": "a b", "n": 3, "x": null});
        assert_eq!(wire::expand_template("bentrix://{home}/{owner}/x{?n,x,y}", &v).unwrap(), "bentrix://lab/a%20b/x?n=3");
        assert!(wire::expand_template("{missing}", &v).is_err());
    }

    /// **A passing refusal does not end a stream, and a rewind is said** (the strict audit of
    /// 2026-11-04, S3/S4): over a stub that answers `busy`, an item, `expired`, a rewind and then an
    /// item that must not be handed, the stream hands the first item and ends with `Rewound` at the
    /// rewind's cursor.
    ///
    /// Mutations (2026-11-04), each red: the retry removed (the `busy` ended the
    /// stream); the rewind not said (the item after it was handed).
    #[test]
    fn a_stream_asks_again_when_busy_and_ends_on_a_rewind_with_its_cursor() {
        use std::net::TcpListener;
        let pages = vec![
            json!({"err": "busy"}),
            json!({"items": [1], "next": "c1"}),
            json!({"err": "expired"}),
            json!({"items": [], "next": "c0", "rewound": true}),
            json!({"items": [2], "next": "c2"}),
        ];
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for (page, conn) in pages.into_iter().zip(listener.incoming()) {
                let mut c = conn.unwrap();
                let mut buf = [0u8; 65536];
                let mut got = Vec::new();
                // The head and its body, by Content-Length.
                let end = |got: &[u8]| got.windows(4).position(|w| w == b"\r\n\r\n");
                loop {
                    let n = c.read(&mut buf).unwrap();
                    got.extend_from_slice(&buf[..n]);
                    if let Some(i) = end(&got) {
                        let head = String::from_utf8_lossy(&got[..i]).to_lowercase();
                        let len: usize = head.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|v| v.trim().parse().ok()).unwrap_or(0);
                        if got.len() >= i + 4 + len || n == 0 {
                            break;
                        }
                    }
                }
                let id: Value = serde_json::from_slice(&got[end(&got).unwrap() + 4..]).unwrap();
                let result = match page["err"].as_str() {
                    Some(m) => json!({"isError": true, "content": [{"type": "text", "text": m}], "_meta": {"bentrix/machine": m}}),
                    None => json!({"structuredContent": page}),
                };
                let body = json!({"jsonrpc": "2.0", "id": id["id"], "result": result}).to_string();
                let _ = c.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes());
            }
        });
        let client = Client::new(format!("http://127.0.0.1:{port}/mcp"), "tok");
        let got: Vec<Result<Value, Error>> = client.watch("bentrix://x", json!({}), None, Some(Duration::from_millis(10))).take(3).collect();
        assert_eq!(got.first(), Some(&Ok(json!(1))), "the busy answer ended the stream: {got:?}");
        assert_eq!(got.get(1), Some(&Err(Error::Rewound { uri: "bentrix://x".into(), cursor: Some("c0".into()) })), "the rewind was not said: {got:?}");
        assert_eq!(got.len(), 2, "the stream went on after the rewind: {got:?}");
    }

    /// **A call that runs out of time is `Error::Timeout`, says it may have been carried out, and is never sent again** (the review's 10.5, and the blocking client's own timeouts answer
    /// the variant the asynchronous one will): over a server that reads the request and never answers, the answer is `Timeout` after the client's allowance and the server has received
    /// ONE request. Mutation: the read error mapped to `Other` - red.
    #[test]
    fn a_call_that_runs_out_of_time_is_a_timeout_and_is_never_sent_again() {
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = seen.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut c = conn.unwrap();
                let mut buf = [0u8; 65536];
                let _ = c.read(&mut buf);
                counter.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(800));
            }
        });
        let client = Client::new(format!("http://127.0.0.1:{port}/mcp"), "tok").with_timeout(Duration::from_millis(150));
        let got = client.call("order_market", json!({"symbol": "XAUUSD"}));
        assert!(matches!(&got, Err(Error::Timeout(m)) if m.contains("may have been carried out")), "{got:?}");
        std::thread::sleep(Duration::from_millis(900));
        assert_eq!(seen.load(Ordering::SeqCst), 1, "the request was sent again after the timeout");
    }

    /// **A pointer at the well-known place leads a client to the account's folder** (`F-1`): followed while its process lives and
    /// the folder holds an endpoint; not followed when the folder has none, when it does not read, or (where `/proc` says) when
    /// the process is gone. Mutation: `pointed_to` always `None` -> red.
    #[test]
    fn a_pointer_leads_to_the_accounts_folder_and_only_while_it_is_true() {
        let d = std::env::temp_dir().join(format!("bx-mcp-client-pointer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let account = d.join("accounts").join("c2474b6b928b71f5").join("agents");
        std::fs::create_dir_all(&account).unwrap();
        let point = |folder: &Path, pid: i64| std::fs::write(d.join(POINTER_FILE), json!({"folder": folder.to_str().unwrap(), "pid": pid}).to_string()).unwrap();
        point(&account, i64::from(std::process::id()));
        assert_eq!(pointed_to(&d), None, "the folder has no endpoint file");
        std::fs::write(account.join(ENDPOINT_FILE), "{}").unwrap();
        assert_eq!(pointed_to(&d), Some(account.clone()));
        std::fs::write(d.join(POINTER_FILE), "not json").unwrap();
        assert_eq!(pointed_to(&d), None);
        #[cfg(unix)]
        {
            point(&account, 4_000_000_000);
            assert_eq!(pointed_to(&d), None, "the process it names is gone");
        }
        let _ = std::fs::remove_dir_all(&d);
        assert_eq!(pointed_to(&d), None, "no pointer");
    }

    /// **A pairing answer is read once, for both clients** (the review's A-3, `wire::pairing_token`): a token is the answer; the wrong secret says the secret file is stale; another refusal says its
    /// status and code; an answer with no token is refused. Mutation (2026-12-05): the `wrong_secret` branch removed - red (the stale-secret sentence is the generic one).
    #[test]
    fn a_pairing_answer_is_read_by_the_wire() {
        assert_eq!(wire::pairing_token(200, r#"{"token": "abc"}"#).unwrap(), "abc");
        let stale = wire::pairing_token(403, r#"{"error": {"code": "wrong_secret", "message": "no"}}"#);
        assert!(matches!(&stale, Err(Error::PairingRefused(m)) if m.contains("new secret at every start")), "{stale:?}");
        let other = wire::pairing_token(429, r#"{"error": {"code": "slow_down", "message": "later"}}"#);
        assert!(matches!(&other, Err(Error::PairingRefused(m)) if m.contains("429") && m.contains("slow_down") && m.contains("later")), "{other:?}");
        assert!(matches!(wire::pairing_token(200, r#"{"token": ""}"#), Err(Error::PairingRefused(m)) if m.contains("no token")));
        let body: Value = serde_json::from_str(&wire::pairing_body("s3", "agent")).unwrap();
        assert_eq!(body, json!({"secret": "s3", "client": {"name": "agent"}}));
    }

    #[test]
    fn base64_and_a_chunked_body() {
        use wire::{base64, dechunk, header_value};
        assert_eq!(base64(b"Man"), "TWFu");
        assert_eq!(base64(b"Ma"), "TWE=");
        assert_eq!(header_value("é"), "=?base64?w6k=?=");
        assert_eq!(dechunk(b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"), b"abcde");
    }
}
