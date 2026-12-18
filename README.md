# den 🦊

The MCP stdio layer for small, hand-written, **tools-only** MCP servers, the
den that [perch](https://github.com/RedFoxxo/perch),
[pounce](https://github.com/RedFoxxo/pounce),
[burrow](https://github.com/RedFoxxo/burrow),
[kit](https://github.com/RedFoxxo/kit) and
[prowl](https://github.com/RedFoxxo/prowl) share.

On crates.io as `mcp-den` (`den` is another crate there); the library is `den`:

```sh
cargo add mcp-den serde_json
cargo add tokio --features rt,macros,io-std
```

- **Both protocol eras.** Clients of 2025-11-25 and earlier open with
  `initialize`. Clients of 2026-07-28 send no handshake: each request names its
  version in `_meta`; den answers `server/discover`, marks results
  `resultType: "complete"`, names the server in `_meta`, adds `ttlMs` and
  `cacheScope` to lists, and refuses unknown versions with `-32022`.
- **Cancellation**: `notifications/cancelled` stops the call; it gets no answer.
- **Panic safety**: a panicking tool answers an internal error.
- **Elicitation** in both eras: `call.peer.request("elicitation/create", …)`
  for handshake-era clients (cancelling the call cancels the question too);
  `Reply::InputRequired` with `call.input_responses` and `call.request_state`
  on the retry for stateless ones.
- **Protocol errors** when a tool needs one: `Reply::error(-32602, "Unknown tool")`.
- **Robust input**: batches, invalid UTF-8 and malformed messages get JSON-RPC
  errors and reading goes on; a closed stdout ends the server.
- **Small**: `serde_json` and `tokio`, nothing else. No schema generation:
  your tool list is sent exactly as you build it, so you control every token.

```rust
use std::sync::Arc;
use serde_json::json;

struct Tools;

impl den::Handler for Tools {
    async fn call(self: Arc<Self>, call: den::Call) -> den::Reply {
        match call.name.as_str() {
            "read_hello" => den::text("hello", false).into(),
            other => den::Reply::error(-32602, format!("Unknown tool: {other}")),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let tools = json!({ "tools": [{
        "name": "read_hello",
        "description": "Says hello.",
        "inputSchema": { "type": "object" },
    }] });
    den::Server::new("hello", env!("CARGO_PKG_VERSION"), tools)
        .instructions("Say hello when asked.")
        .serve(Arc::new(Tools))
        .await;
}
```

Each call runs on its own task; a server whose calls share state (one browser,
one desktop) holds its own lock inside `call`. When stdin closes, den answers
every call already asked for (`OnClose::Finish`, the default; calls waiting on
the client get `PeerError::Closed`) or stops them (`OnClose::Stop`).

Test a handler without a client with `Call::new("read_hello", json!({}))`, or
the whole server with `Server::serve_on` over in-memory pipes
(`tokio::io::duplex`).

## License

MIT
