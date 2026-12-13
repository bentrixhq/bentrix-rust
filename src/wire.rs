//! **The wire**: what a request is, what a response means and what to do next - plain functions of bytes and values, with **no I/O, no sleep and no clock**.
//!
//! Both transports are fed by this module and nothing else decides what an answer means: the blocking one (`lib.rs`, over the standard library's sockets) and the
//! asynchronous one (`aio.rs`, behind the `async` feature, over an asynchronous runtime's). So a retry rule cannot drift between them: where the next step is a wait, a
//! function here *returns the wait* and each transport obeys it with its own sleep. A census (`tests` below) refuses a name of a socket, a thread, a sleep or the clock in
//! this file.
//!
//! The pieces: the request ([`rpc_request`], [`request_bytes`]), the response ([`parse_response`], [`read_sse`], [`rpc_result`]), a tool's answer ([`tool_value`],
//! [`job_handle`]), a resource's ([`resource_json`], [`expand_template`]), a stream's page ([`watch_page`], [`passing_pause`]), a job's state ([`job_step`]) and the
//! catalogue contract ([`check_catalogue`]).

use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::{Error, BUSY, BUSY_RETRIES, BUSY_WAIT_MAX, CLIENT_NAME, CLIENT_VERSION, LONG_POLL_MARGIN, PROTOCOL_VERSION};

/// A stream's call answered with one of these is asked again, after a pause.
pub(crate) const PASSING: [&str; 2] = ["busy", "expired"];
pub(crate) const PASSING_TRIES: u32 = 5;
pub(crate) const PASSING_PAUSE: Duration = Duration::from_millis(500);

/// The wait a busy answer's `data` names, bounded.
pub(crate) fn busy_wait(data: &Value) -> Duration {
    let ms = data["retryAfterMs"].as_f64().filter(|ms| *ms > 0.0).unwrap_or(1000.0);
    Duration::from_secs_f64(ms / 1000.0).min(BUSY_WAIT_MAX)
}

/// **What to do after a refused request**: the wait before it is sent again when it was answered *busy* (it ran nothing, so an order is never sent twice by this)
/// and `attempt` (from 0) has not used the [`BUSY_RETRIES`]; `None` - return the refusal.
pub(crate) fn retry_after(refusal: &Option<Duration>, attempt: u32) -> Option<Duration> {
    refusal.filter(|_| attempt < BUSY_RETRIES)
}

/// **How long one wait of a stream lasts, in the milliseconds the server is told** (S2): `None` is the default thirty seconds, `Some(d)` is `d`. A wait of zero is refused in words: the stream
/// is read forever, so a wait that returns at once would ask the server again at once without end.
pub(crate) fn watch_wait(timeout: Option<Duration>) -> Result<u64, Error> {
    match timeout {
        None => Ok(WATCH_DEFAULT_MS),
        Some(d) => match u64::try_from(d.as_millis()).unwrap_or(u64::MAX) {
            0 => Err(Error::Other("a stream's wait of zero would ask the server again at once and never rest: wait at least a millisecond, or pass None for the default thirty seconds".into())),
            ms => Ok(ms),
        },
    }
}

/// The wait of a stream that is given none.
pub(crate) const WATCH_DEFAULT_MS: u64 = 30_000;

/// A call's allowance: the client's, or - when it asks the server to wait (`timeout_ms`) - that long and [`LONG_POLL_MARGIN`] more.
pub(crate) fn request_timeout(base: Duration, args: &Value) -> Duration {
    match args["timeout_ms"].as_f64() {
        Some(ms) => (Duration::from_secs_f64(ms.max(0.0) / 1000.0) + LONG_POLL_MARGIN).max(base),
        None => base,
    }
}

/// `host:port` and the path of an `http://` URL.
pub(crate) fn split_url(url: &str) -> Result<(String, String), Error> {
    let rest = url.strip_prefix("http://").ok_or_else(|| Error::Other(format!("{url} is not an http:// URL")))?;
    match rest.find('/') {
        Some(i) => Ok((rest[..i].to_string(), rest[i..].to_string())),
        None => Ok((rest.to_string(), "/".to_string())),
    }
}

/// **One POST as bytes**: the request line, the headers, `Connection: close`, the length and the body.
pub(crate) fn request_bytes(host: &str, path: &str, body: &str, headers: &[(&str, String)]) -> Vec<u8> {
    let mut req = format!("POST {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Length: {}\r\n", body.len());
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    let mut out = req.into_bytes();
    out.extend_from_slice(body.as_bytes());
    out
}

/// **A response as the server closed it**: `(status, content type, body)`. The body is everything to the close, cut at a `Content-Length` when one is given and
/// reassembled when chunked.
pub(crate) fn parse_response(url: &str, raw: &[u8]) -> Result<(u16, String, String), Error> {
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| Error::Other(format!("{url}: a response with no head")))?;
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let mut payload = raw[split + 4..].to_vec();
    let status = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    let header = |name: &str| head.lines().skip(1).find_map(|l| l.split_once(':').filter(|(k, _)| k.trim().eq_ignore_ascii_case(name)).map(|(_, v)| v.trim().to_string()));
    if let Some(n) = header("content-length").and_then(|n| n.parse::<usize>().ok()) {
        payload.truncate(n);
    } else if header("transfer-encoding").is_some_and(|t| t.eq_ignore_ascii_case("chunked")) {
        payload = dechunk(&payload);
    }
    Ok((status, header("content-type").unwrap_or_default(), String::from_utf8_lossy(&payload).to_string()))
}

/// A chunked body, reassembled.
pub(crate) fn dechunk(mut b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(i) = b.windows(2).position(|w| w == b"\r\n") {
        let size = usize::from_str_radix(String::from_utf8_lossy(&b[..i]).split(';').next().unwrap_or("").trim(), 16).unwrap_or(0);
        if size == 0 || b.len() < i + 2 + size {
            break;
        }
        out.extend_from_slice(&b[i + 2..i + 2 + size]);
        b = &b[(i + 4 + size).min(b.len())..];
    }
    out
}

/// A header value, or the standard Base64 sentinel when plain ASCII cannot carry it.
pub(crate) fn header_value(v: &str) -> String {
    let safe = v.bytes().all(|c| (0x20..=0x7e).contains(&c)) && v == v.trim() && !(v.starts_with("=?base64?") && v.ends_with("?="));
    if safe {
        v.to_string()
    } else {
        format!("=?base64?{}?=", base64(v.as_bytes()))
    }
}

pub(crate) fn base64(b: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in b.chunks(3) {
        let n = (chunk[0] as u32) << 16 | (*chunk.get(1).unwrap_or(&0) as u32) << 8 | *chunk.get(2).unwrap_or(&0) as u32;
        for k in 0..4 {
            out.push(if k <= chunk.len() { T[(n >> (18 - 6 * k) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

/// Leave out what is null, so the server's own default applies.
pub(crate) fn plain(args: Value) -> Value {
    match args {
        Value::Object(m) => Value::Object(m.into_iter().filter(|(_, v)| !v.is_null()).collect()),
        Value::Null => Value::Object(Map::new()),
        other => other,
    }
}

fn scalar(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

pub(crate) fn escape(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

/// **A workbench's address stands for its three parts**: `bench` given as a
/// `bentrix://<home>/<owner>/bench/<name>` address fills `home`, `owner` and `bench`. Parts given as before are left
/// as they are.
fn from_address(mut values: Value) -> Value {
    let parts: Option<Vec<String>> = values
        .get("bench")
        .and_then(Value::as_str)
        .and_then(|s| s.strip_prefix("bentrix://"))
        .map(|rest| rest.split('/').map(str::to_owned).collect());
    if let (Some(p), Some(m)) = (parts, values.as_object_mut()) {
        if p.len() >= 4 && p[2] == "bench" {
            m.insert("home".into(), Value::from(p[0].clone()));
            m.insert("owner".into(), Value::from(p[1].clone()));
            m.insert("bench".into(), Value::from(p[3].clone()));
        }
    }
    values
}

/// The RFC 6570 subset the catalogue uses: `{name}` and `{?a,b}`. A null optional is left out.
pub(crate) fn expand_template(template: &str, vars: &Value) -> Result<String, Error> {
    let values = from_address(plain(vars.clone()));
    let mut out = String::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let close = rest[open..].find('}').map(|c| open + c).ok_or_else(|| Error::Other(format!("{template} is not a URI template")))?;
        let inner = &rest[open + 1..close];
        if let Some(op) = inner.chars().next().filter(|c| *c == '?' || *c == '&') {
            let pairs: Vec<String> = inner[1..].split(',').filter_map(|n| values.get(n).map(|v| format!("{n}={}", escape(&scalar(v))))).collect();
            if !pairs.is_empty() {
                out.push(op);
                out.push_str(&pairs.join("&"));
            }
        } else {
            let v = values.get(inner).ok_or_else(|| Error::Other(format!("the URI template {template} needs {inner}")))?;
            out.push_str(&escape(&scalar(v)));
        }
        rest = &rest[close + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// The final response on a request-scoped event stream; notifications before it are ignored.
pub(crate) fn read_sse(text: &str, id: u64) -> Result<Value, Error> {
    let mut data: Vec<&str> = Vec::new();
    for line in text.split('\n').chain(std::iter::once("")) {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if !data.is_empty() {
                if let Ok(msg) = serde_json::from_str::<Value>(&data.join("\n")) {
                    if msg["id"].as_u64() == Some(id) && (msg.get("result").is_some() || msg.get("error").is_some()) {
                        return Ok(msg);
                    }
                }
            }
            data.clear();
        } else if let Some(d) = line.strip_prefix("data:") {
            data.push(d.trim_start());
        }
    }
    Err(Error::Other("the stream ended without a response".into()))
}

/// **One request**: the JSON-RPC body (the protocol version, the client's identity and its empty capabilities in `_meta`) and the headers.
pub(crate) fn rpc_request(method: &str, mut params: Map<String, Value>, name: Option<&str>, token: &str, id: u64) -> (String, Vec<(&'static str, String)>) {
    params.insert(
        "_meta".into(),
        json!({
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientInfo": {"name": CLIENT_NAME, "version": CLIENT_VERSION},
            "io.modelcontextprotocol/clientCapabilities": {},
        }),
    );
    let body = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string();
    let mut headers = vec![
        ("Content-Type", "application/json".to_string()),
        ("Accept", "application/json, text/event-stream".to_string()),
        ("MCP-Protocol-Version", PROTOCOL_VERSION.to_string()),
        ("Mcp-Method", method.to_string()),
        ("Authorization", format!("Bearer {token}")),
    ];
    if let Some(n) = name {
        headers.push(("Mcp-Name", header_value(n)));
    }
    (body, headers)
}

/// **What a response means**: its result, or a refusal that carries the wait it names when it is busy.
pub(crate) fn rpc_result(status: u16, ctype: &str, text: &str, id: u64) -> Result<Value, (Error, Option<Duration>)> {
    let msg = if ctype.starts_with("text/event-stream") {
        read_sse(text, id).map_err(|e| (e, None))?
    } else {
        serde_json::from_str::<Value>(text).map_err(|_| (Error::Rpc { code: status as i64, message: format!("HTTP {status} with no JSON-RPC body") }, None))?
    };
    if let Some(err) = msg.get("error").filter(|e| !e.is_null()) {
        let code = err["code"].as_i64().unwrap_or(status as i64);
        let wait = (code == BUSY).then(|| busy_wait(&err["data"]));
        return Err((Error::Rpc { code, message: err["message"].as_str().unwrap_or_default().to_string() }, wait));
    }
    Ok(msg.get("result").cloned().unwrap_or(Value::Null))
}

/// **What a tool's answer means**: the question it cannot answer, the refusal in the product's own words, or the structured content (else the text read as JSON).
pub(crate) fn tool_value(name: &str, res: &Value) -> Result<Value, Error> {
    if res["resultType"] == "input_required" {
        return Err(Error::Other(format!("{name} needs input this client cannot give; answer it in Bentrix's window")));
    }
    let text: String = res["content"].as_array().map(|parts| parts.iter().filter(|p| p["type"] == "text").filter_map(|p| p["text"].as_str()).collect()).unwrap_or_default();
    if res["isError"] == true {
        let machine = res["_meta"]["bentrix/machine"].as_str().map(str::to_owned);
        return Err(Error::Tool { tool: name.to_string(), message: if text.is_empty() { "the tool failed".into() } else { text }, machine });
    }
    if let Some(sc) = res.get("structuredContent").filter(|v| !v.is_null()) {
        return Ok(sc.clone());
    }
    Ok(if text.is_empty() { Value::Object(Map::new()) } else { serde_json::from_str(&text).unwrap_or_else(|_| Value::Object(Map::new())) })
}

/// The handle a long operation's answer names, or `None` when the answer is the result itself.
pub(crate) fn job_handle(raw: &Value) -> Option<String> {
    raw.as_object().filter(|m| m.len() == 1).and_then(|m| m.get("job")).and_then(Value::as_str).map(str::to_string)
}

/// A resource read's content: its one text, read as JSON.
pub(crate) fn resource_json(uri: &str, res: &Value) -> Result<Value, Error> {
    let text = res["contents"][0]["text"].as_str().ok_or_else(|| Error::Other(format!("{uri} answered no text content")))?;
    serde_json::from_str(text).map_err(|e| Error::Other(format!("{uri}: {e}")))
}

/// **A stream's call answered `busy` or `expired`** is asked again, [`PASSING_TRIES`] times, [`PASSING_PAUSE`] apart, rather than ending the stream: the pause, or `None`.
pub(crate) fn passing_pause(error: &Error, tries: u32) -> Option<Duration> {
    match error {
        Error::Tool { machine: Some(m), .. } if PASSING.contains(&m.as_str()) && tries + 1 < PASSING_TRIES => Some(PASSING_PAUSE),
        _ => None,
    }
}

/// **A stream's page** (`{items, next, rewound}`), read: its items (the first to hand last, to `pop`), the cursor to read on from - moved only to the page's own
/// `next`, so a stream stopped anywhere can be opened again from `after=` with nothing lost and nothing twice - and whether it says the clock went back.
pub(crate) fn watch_page(page: &Value, cursor: &Option<String>) -> (Vec<Value>, Option<String>, bool) {
    let mut items = page["items"].as_array().cloned().unwrap_or_default();
    items.reverse();
    let moved = page["next"].as_str().map(str::to_string).or_else(|| cursor.clone());
    (items, moved, page["rewound"] == true)
}

/// **A job's state**: `Ok(Some(result))` when it completed, `Ok(None)` while it runs or waits for the person (to be asked again), its failure raised.
pub(crate) fn job_step(handle: &str, status: &Value) -> Result<Option<Value>, Error> {
    match status["status"].as_str() {
        Some("completed") => Ok(Some(status.get("result").cloned().filter(|r| !r.is_null()).unwrap_or_else(|| Value::Object(Map::new())))),
        Some(s @ ("failed" | "cancelled")) => Err(Error::JobFailed(format!("job {handle} {s}: {}", status["message"].as_str().unwrap_or_default()))),
        _ => Ok(None),
    }
}

/// The error of a job still running when its allowance ended.
pub(crate) fn job_timeout(handle: &str, status: &Value) -> Error {
    Error::Timeout(format!("job {handle} is still {}", status["status"].as_str().unwrap_or("?")))
}

/// **A call that ran out of time**: said once, the same words for both transports - the request may have been carried out.
pub(crate) fn timeout(url: &str, allowance: Duration) -> Error {
    Error::Timeout(format!("{url} did not answer in {:.1} s; the request may have been carried out - read the book before sending it again", allowance.as_secs_f64()))
}

/// **The pairing request's body**: the secret and the name the client pairs under. The secret travels in this one body, over loopback.
pub(crate) fn pairing_body(secret: &str, name: &str) -> String {
    json!({"secret": secret, "client": {"name": name}}).to_string()
}

/// **What the pairing's answer means**: the token, or the refusal in the words the person is told.
pub(crate) fn pairing_token(status: u16, text: &str) -> Result<String, Error> {
    let doc: Value = serde_json::from_str(text).unwrap_or(Value::Null);
    if !(200..300).contains(&status) {
        let code = doc["error"]["code"].as_str().unwrap_or_default();
        if code == "wrong_secret" {
            return Err(Error::PairingRefused("Bentrix refused the secret in the secret file: it writes a new secret at every start".into()));
        }
        return Err(Error::PairingRefused(format!("Bentrix answered the pairing request with HTTP {status} {code}: {}", doc["error"]["message"].as_str().unwrap_or_default())));
    }
    doc["token"].as_str().filter(|t| !t.is_empty()).map(str::to_string).ok_or_else(|| Error::PairingRefused("Bentrix answered the pairing request with no token".into()))
}

/// **The catalogue contract**: a server on another major line than `mine` is refused.
pub(crate) fn check_catalogue(server: &str, mine: &str) -> Result<(), Error> {
    let major = |v: &str| -> Result<u64, Error> {
        let p: Vec<&str> = v.split('.').collect();
        match p.as_slice() {
            [a, b, c] if [a, b, c].iter().all(|x| !x.is_empty() && x.bytes().all(|d| d.is_ascii_digit())) => a.parse().map_err(|_| Error::IncompatibleCatalogue(format!("{v} is not a version major.minor.patch"))),
            _ => Err(Error::IncompatibleCatalogue(format!("{v} is not a version major.minor.patch"))),
        }
    };
    if major(server)? != major(mine)? {
        return Err(Error::IncompatibleCatalogue(format!("this SDK was generated from catalogue {mine}; the server's is {server}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **The wire names nothing that does I/O, sleeps or reads the clock**: both transports are fed by it, so a retry rule is one copy. Mutation: `std::thread::sleep`
    /// written into this file - red.
    #[test]
    fn the_wire_names_nothing_that_does_io_or_sleeps() {
        let text = include_str!("wire.rs");
        let code = &text[..text.find("#[cfg(test)]").expect("the tests start")];
        for forbidden in ["std::net", "std::thread", "std::fs", "std::io", "Instant", "SystemTime", "tokio", "sleep("] {
            assert!(!code.contains(forbidden), "wire.rs names {forbidden}");
        }
    }

    #[test]
    fn a_busy_answer_names_its_wait_and_only_that_one_is_resent_a_bounded_number_of_times() {
        let busy = rpc_result(429, "application/json", r#"{"jsonrpc":"2.0","id":1,"error":{"code":-40001,"message":"slow","data":{"retryAfterMs":250}}}"#, 1).unwrap_err();
        assert_eq!(busy.1, Some(Duration::from_millis(250)));
        assert_eq!(retry_after(&busy.1, 0), Some(Duration::from_millis(250)));
        assert_eq!(retry_after(&busy.1, BUSY_RETRIES - 1), Some(Duration::from_millis(250)));
        assert_eq!(retry_after(&busy.1, BUSY_RETRIES), None, "an eleventh resend");
        let other = rpc_result(404, "application/json", r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"no"}}"#, 1).unwrap_err();
        assert_eq!((other.1, retry_after(&other.1, 0)), (None, None));
        assert_eq!(busy_wait(&json!({"retryAfterMs": 60000})), BUSY_WAIT_MAX);
        assert_eq!(busy_wait(&Value::Null), Duration::from_secs(1));
    }

    #[test]
    fn a_request_is_the_2026_wire_and_a_response_is_read_as_the_server_closed_it() {
        let (body, headers) = rpc_request("tools/call", Map::new(), Some("x"), "TOKEN", 7);
        let sent: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((sent["id"].as_u64(), sent["method"].as_str()), (Some(7), Some("tools/call")));
        assert_eq!(sent["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"], PROTOCOL_VERSION);
        assert!(headers.contains(&("Authorization", "Bearer TOKEN".to_string())) && headers.contains(&("Mcp-Name", "x".to_string())));
        let bytes = request_bytes("127.0.0.1:1", "/mcp", &body, &headers);
        assert!(bytes.starts_with(b"POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:1\r\n") && bytes.ends_with(body.as_bytes()));
        let chunked = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n";
        assert_eq!(parse_response("u", chunked).unwrap(), (200, "text/event-stream".to_string(), "abcde".to_string()));
        let cut = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nabcdef";
        assert_eq!(parse_response("u", cut).unwrap().2, "ab");
        assert!(parse_response("u", b"HTTP/1.1 200").is_err());
    }

    #[test]
    fn what_a_tools_answer_a_stream_page_and_a_job_mean() {
        assert_eq!(tool_value("t", &json!({"structuredContent": {"a": 1}})).unwrap(), json!({"a": 1}));
        assert_eq!(tool_value("t", &json!({"content": [{"type": "text", "text": "{\"b\": 2}"}]})).unwrap(), json!({"b": 2}));
        assert_eq!(tool_value("t", &json!({"content": [{"type": "text", "text": "words"}]})).unwrap(), json!({}));
        let refused = tool_value("t", &json!({"isError": true, "content": [{"type": "text", "text": "no"}], "_meta": {"bentrix/machine": "busy"}})).unwrap_err();
        assert_eq!(refused, Error::Tool { tool: "t".into(), message: "no".into(), machine: Some("busy".into()) });
        assert!(matches!(tool_value("t", &json!({"resultType": "input_required"})), Err(Error::Other(m)) if m.contains("needs input")));
        assert_eq!((job_handle(&json!({"job": "j1"})), job_handle(&json!({"job": "j1", "x": 1}))), (Some("j1".into()), None));
        let (items, cursor, rewound) = watch_page(&json!({"items": [1, 2], "next": "c2"}), &Some("c1".into()));
        assert_eq!((items, cursor, rewound), (vec![json!(2), json!(1)], Some("c2".into()), false));
        assert_eq!(watch_page(&json!({"items": []}), &Some("c1".into())).1, Some("c1".into()), "a page with no next keeps the cursor");
        assert!(watch_page(&json!({"items": [3], "next": "c9", "rewound": true}), &None).2);
        let busy = Error::Tool { tool: "wait_for".into(), message: "later".into(), machine: Some("busy".into()) };
        assert_eq!((passing_pause(&busy, 0), passing_pause(&busy, PASSING_TRIES - 1)), (Some(PASSING_PAUSE), None));
        assert_eq!(passing_pause(&Error::Tool { tool: "t".into(), message: "m".into(), machine: Some("insufficient_scope".into()) }, 0), None);
        assert_eq!(job_step("j", &json!({"status": "completed", "result": {"v": 1}})).unwrap(), Some(json!({"v": 1})));
        assert_eq!(job_step("j", &json!({"status": "awaiting_person"})).unwrap(), None);
        assert!(matches!(job_step("j", &json!({"status": "failed", "message": "boom"})), Err(Error::JobFailed(m)) if m == "job j failed: boom"));
        assert!(check_catalogue("4.14.0", "4.13.1").is_ok() && check_catalogue("5.0.0", "4.13.1").is_err() && check_catalogue("x", "4.13.1").is_err());
    }
}
