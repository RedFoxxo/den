//! **den**: the MCP stdio layer shared by small, hand-written, tools-only MCP servers.
//!
//! One JSON-RPC message per line on stdin and stdout. den answers `initialize`,
//! `server/discover`, `ping`, `tools/list` and `tools/call`, stops a call on
//! `notifications/cancelled`, and turns a panicking tool into an error answer. The tools
//! themselves stay in the server: den hands each call to a [`Handler`].
//!
//! Both eras of the protocol are served. A client of 2025-11-25 or earlier opens with
//! `initialize`; a client of 2026-07-28 or later sends no handshake, names its version in each
//! request's `_meta`, and gets `resultType`, the server's identity and cache hints back.
//!
//! A tool that needs the user (MCP elicitation) asks in the way the client's era allows:
//! [`Peer::request`] sends `elicitation/create` to a handshake-era client and waits for its
//! answer; for a stateless client the tool returns [`Reply::InputRequired`] and reads the
//! client's answers from [`Call::input_responses`] when the client retries the call.
//!
//! ```no_run
//! use std::sync::Arc;
//! use serde_json::json;
//!
//! struct Tools;
//!
//! impl den::Handler for Tools {
//!     async fn call(self: Arc<Self>, call: den::Call) -> den::Reply {
//!         den::text(format!("hello from {}", call.name), false).into()
//!     }
//! }
//!
//! # async fn run() {
//! let list = json!({ "tools": [{ "name": "read_hello", "inputSchema": { "type": "object" } }] });
//! den::Server::new("hello", "1.0.0", list).serve(Arc::new(Tools)).await;
//! # }
//! ```

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinError, JoinSet};

/// The newest revision that opens with `initialize`.
pub const LATEST_HANDSHAKE_VERSION: &str = "2025-11-25";
/// Revisions that open with `initialize`, newest first.
pub const HANDSHAKE_VERSIONS: &[&str] = &[
    LATEST_HANDSHAKE_VERSION,
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
    "2024-10-07",
];
/// Revisions without the handshake, newest first: each request names its version in `_meta`.
pub const STATELESS_VERSIONS: &[&str] = &["2026-07-28"];

const VERSION_KEY: &str = "io.modelcontextprotocol/protocolVersion";
const CLIENT_INFO_KEY: &str = "io.modelcontextprotocol/clientInfo";
const CLIENT_CAPABILITIES_KEY: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER_INFO_KEY: &str = "io.modelcontextprotocol/serverInfo";
const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
/// How long a stateless client may keep the tool list: it never changes while a server runs.
const LIST_TTL_MS: u64 = 3_600_000;

/// What happens to tool calls still running when the client closes stdin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OnClose {
    /// Every call already asked for is answered before [`Server::serve`] returns. A call
    /// waiting on [`Peer::request`] gets [`PeerError::Closed`], since nobody is left to answer.
    #[default]
    Finish,
    /// Running calls are stopped; answers already queued still go out.
    Stop,
}

/// One `tools/call`, as the [`Handler`] receives it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Call {
    /// The tool's name.
    pub name: String,
    /// The tool's arguments (`Null` when the client sent none).
    pub arguments: Value,
    /// Whether the request came from a stateless (2026-07-28 or later) client.
    pub stateless: bool,
    /// The client's capabilities: from `initialize`, or this request's `_meta`.
    pub client_capabilities: Value,
    /// Stateless retries only: the client's answers to the [`Reply::InputRequired`] of the
    /// previous round, keyed as the tool asked.
    pub input_responses: Option<Value>,
    /// Stateless retries only: the `requestState` the tool returned in the previous round.
    pub request_state: Option<String>,
    /// Sends requests to a handshake-era client (see [`Peer::request`]).
    pub peer: Peer,
}

impl Call {
    /// A handshake-era call without a client, for testing a [`Handler`] directly. Its
    /// [`Peer::request`] answers [`PeerError::Closed`].
    pub fn new(name: impl Into<String>, arguments: Value) -> Self {
        Call {
            name: name.into(),
            arguments,
            stateless: false,
            client_capabilities: Value::Null,
            input_responses: None,
            request_state: None,
            peer: Peer::detached(),
        }
    }

    /// The same call with these client capabilities (testing).
    pub fn with_client_capabilities(mut self, capabilities: Value) -> Self {
        self.client_capabilities = capabilities;
        self
    }

    /// Whether the client can show a form to the user (`elicitation` with form mode).
    pub fn can_elicit_forms(&self) -> bool {
        match self.client_capabilities.get("elicitation") {
            // An empty object means form mode only.
            Some(Value::Object(modes)) => modes.is_empty() || modes.contains_key("form"),
            _ => false,
        }
    }
}

/// What a tool call answers.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Reply {
    /// The `CallToolResult`, a JSON object (see [`text`]).
    Done(Value),
    /// Stateless clients only: the input the client must gather before it retries the call.
    /// A handshake-era client gets an `isError` result instead.
    InputRequired(InputRequired),
    /// A JSON-RPC error instead of a result, for protocol-level failures (for example
    /// `-32602` for an unknown tool).
    Error {
        /// The JSON-RPC error code.
        code: i64,
        /// A short description.
        message: String,
        /// Extra details, if any.
        data: Option<Value>,
    },
}

impl Reply {
    /// A JSON-RPC error without extra data.
    pub fn error(code: i64, message: impl Into<String>) -> Self {
        Reply::Error {
            code,
            message: message.into(),
            data: None,
        }
    }
}

impl From<Value> for Reply {
    fn from(result: Value) -> Self {
        Reply::Done(result)
    }
}

impl From<InputRequired> for Reply {
    fn from(input: InputRequired) -> Self {
        Reply::InputRequired(input)
    }
}

/// An `InputRequiredResult`: requests for the client (`{"key": {"method":
/// "elicitation/create", "params": {...}}}`) and/or state the client sends back on its retry.
#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub struct InputRequired {
    /// The requests, keyed; the client's answers come back under the same keys.
    pub input_requests: Option<Value>,
    /// Opaque state the client hands back as `requestState` on its retry.
    pub request_state: Option<String>,
}

impl InputRequired {
    /// Asks the client these requests (a JSON object of keyed requests).
    pub fn requests(requests: Value) -> Self {
        InputRequired {
            input_requests: Some(requests),
            request_state: None,
        }
    }

    /// The same, with state the client returns on its retry.
    pub fn with_state(mut self, state: impl Into<String>) -> Self {
        self.request_state = Some(state.into());
        self
    }
}

/// Why a request to the client got no result.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PeerError {
    /// Stateless clients take no requests from the server: use [`Reply::InputRequired`].
    Stateless,
    /// The client is gone (stdin closed), or the call has no client (see [`Call::new`]).
    Closed,
    /// The client answered with a JSON-RPC error (the `error` object).
    Refused(Value),
}

impl fmt::Display for PeerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PeerError::Stateless => f.write_str("a stateless client takes no server requests"),
            PeerError::Closed => f.write_str("the client is gone"),
            PeerError::Refused(error) => {
                let message = error.get("message").and_then(Value::as_str);
                write!(
                    f,
                    "the client refused: {}",
                    message.unwrap_or("no reason given")
                )
            }
        }
    }
}

impl std::error::Error for PeerError {}

/// The way back to the client, for requests the server sends it.
#[derive(Clone)]
pub struct Peer {
    out: Option<mpsc::UnboundedSender<String>>,
    shared: Arc<PeerState>,
    stateless: bool,
}

impl fmt::Debug for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Peer")
            .field("stateless", &self.stateless)
            .finish()
    }
}

/// Requests waiting for the client's answer, by id, and whether the client is gone.
type Waiting = (
    HashMap<String, oneshot::Sender<Result<Value, PeerError>>>,
    bool,
);

#[derive(Default)]
struct PeerState {
    waiting: Mutex<Waiting>,
    next: AtomicU64,
}

/// Forgets a request nobody waits for any more (its call was cancelled), and tells the client.
struct Forget<'a> {
    peer: &'a Peer,
    id: String,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        let pending = self.peer.shared.waiting.lock().unwrap().0.remove(&self.id);
        if pending.is_some()
            && let Some(out) = &self.peer.out
        {
            let cancelled = json!({ "jsonrpc": "2.0", "method": "notifications/cancelled",
                "params": { "requestId": self.id, "reason": "The tool call was cancelled." } });
            let _ = out.send(cancelled.to_string());
        }
    }
}

impl Peer {
    fn new(out: mpsc::UnboundedSender<String>) -> Self {
        Peer {
            out: Some(out),
            shared: Arc::default(),
            stateless: false,
        }
    }

    fn detached() -> Self {
        Peer {
            out: None,
            shared: Arc::default(),
            stateless: false,
        }
    }

    /// Sends `method` to the client and waits for its result. If the call is cancelled while
    /// waiting, den tells the client the request is cancelled too.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, PeerError> {
        if self.stateless {
            return Err(PeerError::Stateless);
        }
        let Some(out) = &self.out else {
            return Err(PeerError::Closed);
        };
        let id = format!(
            "den-{}",
            self.shared.next.fetch_add(1, Ordering::Relaxed) + 1
        );
        let (sender, receiver) = oneshot::channel();
        {
            let mut waiting = self.shared.waiting.lock().unwrap();
            if waiting.1 {
                return Err(PeerError::Closed);
            }
            waiting.0.insert(id.clone(), sender);
        }
        let _forget = Forget {
            peer: self,
            id: id.clone(),
        };
        let line = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        out.send(line.to_string()).map_err(|_| PeerError::Closed)?;
        receiver.await.unwrap_or(Err(PeerError::Closed))
    }

    /// Hands the client's answer to the request waiting for it; false when none was.
    fn answer(&self, message: &Value) -> bool {
        let Some(id) = message.get("id").and_then(Value::as_str) else {
            return false;
        };
        let Some(sender) = self.shared.waiting.lock().unwrap().0.remove(id) else {
            return false;
        };
        let answer = match message.get("error") {
            Some(error) => Err(PeerError::Refused(error.clone())),
            None => Ok(message.get("result").cloned().unwrap_or_default()),
        };
        let _ = sender.send(answer);
        true
    }

    /// The client is gone: every waiting request ends, and no new one starts.
    fn close(&self) {
        let mut waiting = self.shared.waiting.lock().unwrap();
        waiting.1 = true;
        for (_, sender) in waiting.0.drain() {
            let _ = sender.send(Err(PeerError::Closed));
        }
    }
}

/// The server's tools. den calls [`Handler::call`] once per `tools/call`, each on its own task;
/// a handler that must run calls one at a time holds its own lock.
pub trait Handler: Send + Sync + 'static {
    /// Runs one call: its `CallToolResult` (see [`text`]), the input a stateless client must
    /// gather first, or a JSON-RPC error.
    fn call(self: Arc<Self>, call: Call) -> impl Future<Output = Reply> + Send;
}

/// A `CallToolResult` with one text block.
pub fn text(text: impl Into<String>, is_error: bool) -> Value {
    let mut result = json!({ "content": [{ "type": "text", "text": text.into() }] });
    if is_error {
        result["isError"] = json!(true);
    }
    result
}

/// An MCP server on stdio: its identity, optional instructions and its tool list.
pub struct Server {
    name: String,
    version: String,
    instructions: Option<String>,
    tools: Value,
    on_close: OnClose,
    client_name: Arc<OnceLock<String>>,
}

/// A call under way: its request id, its era, and how to stop it.
struct Running {
    id: Value,
    stateless: bool,
}

impl Server {
    /// `tools` is the whole `tools/list` result (`{"tools": [...]}`), sent as it is.
    ///
    /// # Panics
    ///
    /// If `tools` is not a JSON object.
    pub fn new(name: impl Into<String>, version: impl Into<String>, tools: Value) -> Self {
        assert!(
            tools.is_object(),
            "den: the tool list must be an object like {{\"tools\": [...]}}"
        );
        Server {
            name: name.into(),
            version: version.into(),
            instructions: None,
            tools,
            on_close: OnClose::default(),
            client_name: Arc::default(),
        }
    }

    /// Guidance for the model, sent once per session (`initialize` and `server/discover`).
    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = Some(instructions.into());
        self
    }

    /// What happens to running calls when stdin closes; [`OnClose::Finish`] by default.
    pub fn on_close(mut self, on_close: OnClose) -> Self {
        self.on_close = on_close;
        self
    }

    /// Receives the name the client gives itself (`clientInfo.name`), once it is known.
    pub fn client_name(&self) -> Arc<OnceLock<String>> {
        self.client_name.clone()
    }

    /// Serves on stdin and stdout until stdin closes (or stdout fails).
    pub async fn serve<H: Handler>(self, handler: Arc<H>) {
        self.serve_on(tokio::io::stdin(), tokio::io::stdout(), handler)
            .await;
    }

    /// Serves on any pair of streams, one JSON-RPC message per line, until `input` ends (or
    /// `output` fails).
    pub async fn serve_on<H: Handler>(
        self,
        input: impl AsyncRead + Unpin,
        output: impl AsyncWrite + Unpin + Send + 'static,
        handler: Arc<H>,
    ) {
        let (out, lines_out) = mpsc::unbounded_channel::<String>();
        let (close_writer, writer_closing) = oneshot::channel::<()>();
        let mut writer = tokio::spawn(write_lines(output, lines_out, writer_closing));
        let mut session = Session {
            server: self,
            handler,
            out: out.clone(),
            peer: Peer::new(out),
            capabilities: Value::Null,
            calls: JoinSet::new(),
            running: HashMap::new(),
            by_request: HashMap::new(),
        };
        let mut lines = BufReader::new(input).split(b'\n');
        let mut reading = true;
        let mut writer_done = false;
        loop {
            if !reading && session.calls.is_empty() {
                break;
            }
            tokio::select! {
                line = lines.next_segment(), if reading => match line {
                    Ok(Some(line)) => session.receive(&line),
                    // The client is gone (or stdin failed).
                    _ => {
                        reading = false;
                        session.peer.close();
                        if session.server.on_close == OnClose::Stop {
                            session.calls.abort_all();
                        }
                    }
                },
                Some(finished) = session.calls.join_next_with_id() => session.finished(finished),
                // stdout failed: nobody reads the answers, so nothing is left to do.
                _ = &mut writer, if !writer_done => {
                    writer_done = true;
                    reading = false;
                    session.peer.close();
                    session.calls.abort_all();
                }
            }
        }
        // Every sender may not be gone (a handler can keep a Peer): end the writer explicitly,
        // after what is queued.
        drop(session);
        let _ = close_writer.send(());
        if !writer_done {
            let _ = writer.await;
        }
    }

    fn info(&self) -> Value {
        json!({ "name": self.name, "version": self.version })
    }

    /// A result as a stateless request gets it: marked complete and naming the server.
    fn stateless(&self, mut result: Value) -> Value {
        if let Some(fields) = result.as_object_mut() {
            fields
                .entry("resultType")
                .or_insert_with(|| json!("complete"));
            let meta = fields.entry("_meta").or_insert_with(|| json!({}));
            if !meta.is_object() {
                *meta = json!({});
            }
            meta[SERVER_INFO_KEY] = self.info();
        }
        result
    }

    /// A result a stateless client may cache for [`LIST_TTL_MS`].
    fn cacheable(&self, mut result: Value) -> Value {
        result["ttlMs"] = json!(LIST_TTL_MS);
        result["cacheScope"] = json!("private");
        self.stateless(result)
    }

    fn internal_error(&self) -> Value {
        text(format!("{}: internal error", self.name), true)
    }
}

/// Writes queued lines until every sender is gone or `closing` fires (then what is queued
/// still goes out). Returns early when `output` fails.
async fn write_lines(
    mut output: impl AsyncWrite + Unpin,
    mut lines: mpsc::UnboundedReceiver<String>,
    mut closing: oneshot::Receiver<()>,
) {
    let mut open = true;
    loop {
        let line = tokio::select! {
            biased;
            line = lines.recv() => line,
            _ = &mut closing, if open => {
                open = false;
                lines.close();
                continue;
            }
        };
        let Some(line) = line else { return };
        let written = async {
            output.write_all(line.as_bytes()).await?;
            output.write_all(b"\n").await?;
            output.flush().await
        };
        if written.await.is_err() {
            return;
        }
    }
}

/// One connection's state.
struct Session<H: Handler> {
    server: Server,
    handler: Arc<H>,
    out: mpsc::UnboundedSender<String>,
    peer: Peer,
    /// Capabilities the client declared in `initialize`, for handshake-era calls.
    capabilities: Value,
    calls: JoinSet<Reply>,
    running: HashMap<tokio::task::Id, Running>,
    /// Running calls by request id (its JSON text: `1` and `"1"` are different ids).
    by_request: HashMap<String, AbortHandle>,
}

impl<H: Handler> Session<H> {
    fn send(&self, line: String) {
        let _ = self.out.send(line);
    }

    fn reply(&self, id: Value, result: Value) {
        self.send(json!({ "jsonrpc": "2.0", "id": id, "result": result }).to_string());
    }

    fn error(&self, id: Value, code: i64, message: &str) {
        self.send(
            json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
                .to_string(),
        );
    }

    /// One line from the client.
    fn receive(&mut self, line: &[u8]) {
        if line.iter().all(u8::is_ascii_whitespace) {
            return;
        }
        let message = match std::str::from_utf8(line).map(serde_json::from_str::<Value>) {
            Ok(Ok(message)) => message,
            _ => return self.error(Value::Null, -32700, "Parse error"),
        };
        let Some(fields) = message.as_object() else {
            // Batches were removed in 2025-06-18; anything else is not a message.
            return self.error(Value::Null, -32600, "Invalid Request: one message per line");
        };
        let id = fields.get("id").cloned();
        let method = match fields.get("method") {
            Some(Value::String(method)) => Some(method.as_str()),
            Some(_) => return self.error(id.unwrap_or_default(), -32600, "Invalid Request"),
            None => None,
        };
        let Some(method) = method else {
            // The client's answer to a request the server sent it.
            if !self.peer.answer(&message)
                && let Some(id) = id
                && !fields.contains_key("result")
                && !fields.contains_key("error")
            {
                self.error(id, -32600, "Invalid Request: no method");
            }
            return;
        };
        let params = fields.get("params").cloned().unwrap_or(Value::Null);
        let Some(id) = id else {
            // A notification: only a cancellation needs anything done.
            if method == "notifications/cancelled"
                && let Some(asked) = params.get("requestId")
                && let Some(handle) = self.by_request.remove(&asked.to_string())
            {
                handle.abort();
            }
            return;
        };
        self.request(id, method, params);
    }

    fn request(&mut self, id: Value, method: &str, params: Value) {
        let server = &self.server;
        if let Some(name) = params
            .pointer("/clientInfo/name")
            .or_else(|| params.get("_meta")?.get(CLIENT_INFO_KEY)?.get("name"))
            .and_then(Value::as_str)
        {
            let _ = server.client_name.set(name.to_string());
        }
        // A version in `_meta` makes the request stateless (2026-07-28); none keeps the old era.
        let stateless = match requested_version(&params) {
            Some(asked) if STATELESS_VERSIONS.contains(&asked) => true,
            // An older version named in `_meta` is served as that era: no handshake needed.
            Some(asked) if HANDSHAKE_VERSIONS.contains(&asked) => false,
            Some(asked) if method != "initialize" => {
                let refused = json!({ "jsonrpc": "2.0", "id": id, "error": {
                    "code": UNSUPPORTED_PROTOCOL_VERSION,
                    "message": "Unsupported protocol version",
                    "data": { "supported": all_versions(), "requested": asked },
                } });
                return self.send(refused.to_string());
            }
            _ => false,
        };
        match method {
            "server/discover" => {
                let mut result = json!({
                    "supportedVersions": all_versions(),
                    "capabilities": { "tools": {} },
                });
                if let Some(instructions) = &server.instructions {
                    result["instructions"] = json!(instructions);
                }
                self.reply(id, server.cacheable(result));
            }
            "initialize" => {
                let asked = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let version = if HANDSHAKE_VERSIONS.contains(&asked) {
                    asked
                } else {
                    LATEST_HANDSHAKE_VERSION
                };
                let mut result = json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": {} },
                    "serverInfo": server.info(),
                });
                if let Some(instructions) = &server.instructions {
                    result["instructions"] = json!(instructions);
                }
                self.capabilities = params.get("capabilities").cloned().unwrap_or_default();
                self.reply(id, result);
            }
            // Gone in 2026-07-28, still answered: handshake-era clients need it.
            "ping" => {
                let result = if stateless {
                    server.stateless(json!({}))
                } else {
                    json!({})
                };
                self.reply(id, result);
            }
            "tools/list" => {
                let result = if stateless {
                    server.cacheable(server.tools.clone())
                } else {
                    server.tools.clone()
                };
                self.reply(id, result);
            }
            "tools/call" => self.call(id, stateless, &params),
            _ => self.error(id, -32601, "Method not found"),
        }
    }

    fn call(&mut self, id: Value, stateless: bool, params: &Value) {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return self.error(id, -32602, "Invalid params: tools/call needs a tool name");
        };
        let call = Call {
            name: name.to_string(),
            arguments: params.get("arguments").cloned().unwrap_or(Value::Null),
            stateless,
            client_capabilities: if stateless {
                params
                    .pointer("/_meta")
                    .and_then(|m| m.get(CLIENT_CAPABILITIES_KEY))
                    .cloned()
                    .unwrap_or_default()
            } else {
                self.capabilities.clone()
            },
            input_responses: params.get("inputResponses").cloned(),
            request_state: params
                .get("requestState")
                .and_then(Value::as_str)
                .map(str::to_string),
            peer: Peer {
                stateless,
                ..self.peer.clone()
            },
        };
        // Its own task: a panic in the tool answers this call with an error.
        let handle = self.calls.spawn(self.handler.clone().call(call));
        self.by_request.insert(id.to_string(), handle.clone());
        self.running.insert(handle.id(), Running { id, stateless });
    }

    /// A call ended: answer it, unless the client cancelled it.
    fn finished(&mut self, finished: Result<(tokio::task::Id, Reply), JoinError>) {
        let (task, reply) = match finished {
            Ok((task, reply)) => (task, Some(reply)),
            Err(e) if e.is_cancelled() => (e.id(), None),
            Err(e) => (e.id(), Some(Reply::Done(Value::Null))),
        };
        let Some(Running { id, stateless }) = self.running.remove(&task) else {
            return;
        };
        self.by_request.remove(&id.to_string());
        let server = &self.server;
        let result = match reply {
            // Cancelled by the client: nothing is sent.
            None => return,
            Some(Reply::Done(result)) if result.is_object() => result,
            Some(Reply::InputRequired(input))
                if stateless
                    && (input.input_requests.is_some() || input.request_state.is_some()) =>
            {
                let mut asked = json!({ "resultType": "input_required" });
                if let Some(requests) = input.input_requests {
                    asked["inputRequests"] = requests;
                }
                if let Some(state) = input.request_state {
                    asked["requestState"] = json!(state);
                }
                return self.reply(id, server.stateless(asked));
            }
            Some(Reply::Error {
                code,
                message,
                data,
            }) => {
                let mut error = json!({ "code": code, "message": message });
                if let Some(data) = data {
                    error["data"] = data;
                }
                let line = json!({ "jsonrpc": "2.0", "id": id, "error": error });
                return self.send(line.to_string());
            }
            // A panic, a result that is not an object, or input a handshake-era client cannot give.
            Some(_) => server.internal_error(),
        };
        let result = if stateless {
            server.stateless(result)
        } else {
            result
        };
        self.reply(id, result);
    }
}

/// Every version served: the stateless ones first, then those that open with `initialize`.
fn all_versions() -> Vec<&'static str> {
    STATELESS_VERSIONS
        .iter()
        .chain(HANDSHAKE_VERSIONS)
        .copied()
        .collect()
}

/// The protocol version a request names in its `_meta` (2026-07-28 and later), if any.
fn requested_version(params: &Value) -> Option<&str> {
    params.get("_meta")?.get(VERSION_KEY)?.as_str()
}

#[cfg(test)]
mod tests;
