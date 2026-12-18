# Changelog

Versions follow [Semantic Versioning](https://semver.org/).

## 0.1.0 — 2026-12-18

The MCP stdio layer of perch, pounce, burrow, kit and prowl, in one crate.

- Both protocol eras: `initialize` for 2025-11-25 and earlier; per-request
  `_meta` versions, `server/discover`, `resultType` and cache hints for
  2026-07-28. An unknown version gets `-32022` with the supported list.
- `notifications/cancelled` stops the call, which gets no answer.
- A panicking tool answers an internal error instead of nothing.
- `OnClose::Finish` (answer every call before returning) or `OnClose::Stop`.
- Server instructions, the client's name and capabilities.
- Elicitation in both eras: `Peer::request` for handshake-era clients (a
  cancelled call cancels its question at the client too);
  `Reply::InputRequired`, `Call::input_responses` and `Call::request_state`
  for stateless ones.
- `Reply::Error` for JSON-RPC errors; results that are not objects become an
  internal error instead of a panic.
- Batches, invalid UTF-8 and malformed messages get JSON-RPC errors; a closed
  output ends the server.
- `Call::new` for testing a handler without a client.
