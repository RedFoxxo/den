use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};

use super::*;

/// `echo` answers its arguments, `slow` after 50 ms, `hang` never, `boom` panics, `ask` asks
/// the user (a request to a handshake-era client, input_required to a stateless one).
struct Tools;

impl Handler for Tools {
    async fn call(self: Arc<Self>, call: Call) -> Reply {
        match call.name.as_str() {
            "echo" => json!({
                "content": [{ "type": "text", "text": call.arguments.to_string() }],
                "capabilities": call.client_capabilities,
            })
            .into(),
            "slow" => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                text("slow done", false).into()
            }
            "hang" => std::future::pending().await,
            "boom" => panic!("boom"),
            "ask" if call.stateless => match &call.input_responses {
                None => InputRequired::requests(json!({ "q": {
                    "method": "elicitation/create",
                    "params": { "message": "ok?" },
                } }))
                .with_state("round-1")
                .into(),
                Some(answers) => text(
                    format!(
                        "said {} in {}",
                        answers["q"]["action"],
                        call.request_state.as_deref().unwrap_or("?")
                    ),
                    false,
                )
                .into(),
            },
            "ask" => match call
                .peer
                .request("elicitation/create", json!({ "message": "ok?" }))
                .await
            {
                Ok(result) => text(format!("said {}", result["action"]), false).into(),
                Err(e) => text(format!("{e:?}"), true).into(),
            },
            "keep" => {
                // A handler that keeps a way to the client after its call ended.
                tokio::spawn(async move {
                    let _kept = call.peer;
                    std::future::pending::<()>().await;
                });
                text("kept", false).into()
            }
            "list" => json!(["not", "an", "object"]).into(),
            "ask_handshake_only" => InputRequired::requests(json!({})).into(),
            other => Reply::error(-32602, format!("Unknown tool: {other}")),
        }
    }
}

fn list() -> Value {
    json!({ "tools": [{ "name": "echo", "inputSchema": { "type": "object" } }] })
}

fn server() -> Server {
    Server::new("test", "1.2.3", list())
}

/// Writes `requests`, closes the input, and returns every answer in id order.
async fn exchange(server: Server, requests: &[Value]) -> Vec<Value> {
    let input: String = requests.iter().map(|r| format!("{r}\n")).collect();
    let (output, written) = tokio::io::duplex(1 << 20);
    server
        .serve_on(input.as_bytes(), output, Arc::new(Tools))
        .await;
    let mut answers = read_all(written).await;
    answers.sort_by_key(|a| a["id"].as_u64());
    answers
}

async fn read_all(written: DuplexStream) -> Vec<Value> {
    let mut lines = BufReader::new(written).lines();
    let mut answers = Vec::new();
    while let Ok(Some(line)) = lines.next_line().await {
        answers.push(serde_json::from_str(&line).unwrap());
    }
    answers
}

fn initialize(id: u64, version: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"initialize","params":{
        "protocolVersion": version,
        "capabilities": { "elicitation": {} },
        "clientInfo": { "name": "old-client", "version": "0" },
    }})
}

fn meta(version: &str) -> Value {
    json!({ "_meta": {
        VERSION_KEY: version,
        CLIENT_CAPABILITIES_KEY: { "sampling": {} },
        CLIENT_INFO_KEY: { "name": "new-client", "version": "0" },
    } })
}

fn call(id: u64, name: &str, meta_of: Option<&str>) -> Value {
    let mut params = meta_of.map(meta).unwrap_or_else(|| json!({}));
    params["name"] = json!(name);
    params["arguments"] = json!({ "a": 1 });
    json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": params })
}

#[tokio::test]
async fn a_handshake_client_gets_plain_results_and_its_capabilities_reach_the_tool() {
    let server = server().instructions("Be kind.");
    let name = server.client_name();
    let answers = exchange(
        server,
        &[
            initialize(1, "2025-06-18"),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
            call(3, "echo", None),
            json!({"jsonrpc":"2.0","id":4,"method":"ping"}),
        ],
    )
    .await;
    let init = &answers[0]["result"];
    assert_eq!(init["protocolVersion"], "2025-06-18");
    assert_eq!(
        init["serverInfo"],
        json!({ "name": "test", "version": "1.2.3" })
    );
    assert_eq!(init["capabilities"], json!({ "tools": {} }));
    assert_eq!(init["instructions"], "Be kind.");
    assert_eq!(answers[1]["result"], list());
    assert_eq!(answers[2]["result"]["content"][0]["text"], r#"{"a":1}"#);
    assert_eq!(
        answers[2]["result"]["capabilities"],
        json!({ "elicitation": {} })
    );
    assert!(answers[2]["result"].get("resultType").is_none());
    assert_eq!(answers[3]["result"], json!({}));
    assert_eq!(name.get().map(String::as_str), Some("old-client"));
}

#[tokio::test]
async fn an_unknown_handshake_version_gets_the_latest() {
    let answers = exchange(server(), &[initialize(1, "1999-01-01")]).await;
    assert_eq!(
        answers[0]["result"]["protocolVersion"],
        LATEST_HANDSHAKE_VERSION
    );
}

#[tokio::test]
async fn a_stateless_client_discovers_lists_and_calls_without_a_handshake() {
    let server = server().instructions("Be kind.");
    let name = server.client_name();
    let mut list_request = json!({"jsonrpc":"2.0","id":2,"method":"tools/list"});
    list_request["params"] = meta("2026-07-28");
    let answers = exchange(
        server,
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":meta("2026-07-28")}),
            list_request,
            call(3, "echo", Some("2026-07-28")),
        ],
    )
    .await;
    let discovered = &answers[0]["result"];
    assert_eq!(discovered["supportedVersions"], json!(all_versions()));
    assert_eq!(discovered["supportedVersions"][0], "2026-07-28");
    assert_eq!(discovered["capabilities"], json!({ "tools": {} }));
    assert_eq!(discovered["instructions"], "Be kind.");
    assert_eq!(discovered["resultType"], "complete");
    assert_eq!(discovered["ttlMs"], LIST_TTL_MS);
    assert_eq!(discovered["cacheScope"], "private");
    assert_eq!(discovered["_meta"][SERVER_INFO_KEY]["name"], "test");
    let listed = &answers[1]["result"];
    assert_eq!(listed["tools"], list()["tools"]);
    assert_eq!(listed["ttlMs"], LIST_TTL_MS);
    let called = &answers[2]["result"];
    assert_eq!(called["resultType"], "complete");
    assert_eq!(called["capabilities"], json!({ "sampling": {} }));
    assert_eq!(called["_meta"][SERVER_INFO_KEY]["version"], "1.2.3");
    assert_eq!(name.get().map(String::as_str), Some("new-client"));
}

#[tokio::test]
async fn an_unknown_version_in_meta_is_refused_with_every_supported_one() {
    let answers = exchange(server(), &[call(1, "echo", Some("1900-01-01"))]).await;
    let refused = &answers[0]["error"];
    assert_eq!(refused["code"], UNSUPPORTED_PROTOCOL_VERSION);
    assert_eq!(refused["data"]["supported"], json!(all_versions()));
    assert_eq!(refused["data"]["requested"], "1900-01-01");
}

#[tokio::test]
async fn an_older_version_in_meta_is_served_as_that_era() {
    let answers = exchange(server(), &[call(1, "echo", Some("2025-11-25"))]).await;
    assert!(answers[0]["result"].get("resultType").is_none());
    assert_eq!(answers[0]["result"]["content"][0]["text"], r#"{"a":1}"#);
}

#[tokio::test]
async fn bad_input_gets_json_rpc_errors() {
    let input = "not json\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"resources/list\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{}}\n";
    let (output, written) = tokio::io::duplex(1 << 16);
    server()
        .serve_on(input.as_bytes(), output, Arc::new(Tools))
        .await;
    let answers = read_all(written).await;
    assert_eq!(answers[0]["error"]["code"], -32700);
    assert_eq!(answers[1]["error"]["code"], -32601);
    assert_eq!(answers[2]["error"]["code"], -32602);
}

#[tokio::test]
async fn a_panicking_tool_answers_an_internal_error() {
    let answers = exchange(server(), &[call(1, "boom", None)]).await;
    assert_eq!(answers[0]["result"], text("test: internal error", true));
}

#[tokio::test]
async fn every_call_is_answered_before_serve_returns_by_default() {
    let answers = exchange(server(), &[call(1, "slow", None)]).await;
    assert_eq!(answers[0]["result"], text("slow done", false));
}

#[tokio::test]
async fn a_cancelled_call_stops_and_gets_no_answer() {
    let (mut client, server_in) = tokio::io::duplex(1 << 16);
    let (output, written) = tokio::io::duplex(1 << 16);
    let serving = tokio::spawn(server().serve_on(server_in, output, Arc::new(Tools)));
    for message in [
        call(1, "hang", None),
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"user"}}),
        call(2, "echo", None),
    ] {
        client
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }
    drop(client);
    // OnClose::Finish waits for every call: only the cancellation lets it return.
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .expect("the cancelled call kept the server waiting")
        .unwrap();
    let answers = read_all(written).await;
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0]["id"], 2);
}

#[tokio::test]
async fn on_close_stop_ends_running_calls_but_sends_what_is_queued() {
    let answers = tokio::time::timeout(
        Duration::from_secs(5),
        exchange(
            server().on_close(OnClose::Stop),
            &[
                json!({"jsonrpc":"2.0","id":1,"method":"ping"}),
                call(2, "hang", None),
            ],
        ),
    )
    .await
    .expect("a hanging call kept the server open");
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0]["id"], 1);
}

#[test]
fn text_results_mark_errors_only_when_asked() {
    assert_eq!(
        text("hi", false),
        json!({ "content": [{ "type": "text", "text": "hi" }] })
    );
    assert_eq!(text("no", true)["isError"], true);
}

/// A client on the other end of two pipes: it writes lines and reads the server's.
struct Client {
    to_server: DuplexStream,
    from_server: tokio::io::Lines<BufReader<DuplexStream>>,
    serving: tokio::task::JoinHandle<()>,
}

impl Client {
    fn start() -> Client {
        let (to_server, server_in) = tokio::io::duplex(1 << 16);
        let (server_out, from_server) = tokio::io::duplex(1 << 16);
        let serving = tokio::spawn(server().serve_on(server_in, server_out, Arc::new(Tools)));
        Client {
            to_server,
            from_server: BufReader::new(from_server).lines(),
            serving,
        }
    }

    async fn send(&mut self, message: Value) {
        self.to_server
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn receive(&mut self) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), self.from_server.next_line())
            .await
            .expect("the server said nothing")
            .unwrap()
            .expect("the server closed");
        serde_json::from_str(&line).unwrap()
    }
}

#[tokio::test]
async fn a_handshake_client_is_asked_and_its_answer_reaches_the_tool() {
    let mut client = Client::start();
    client.send(initialize(1, "2025-11-25")).await;
    client.receive().await;
    client.send(call(2, "ask", None)).await;
    let asked = client.receive().await;
    assert_eq!(asked["method"], "elicitation/create");
    assert_eq!(asked["params"]["message"], "ok?");
    let answer = json!({ "jsonrpc": "2.0", "id": asked["id"], "result": { "action": "accept" } });
    client.send(answer).await;
    let done = client.receive().await;
    assert_eq!(done["id"], 2);
    assert_eq!(done["result"], text(r#"said "accept""#, false));
}

#[tokio::test]
async fn a_refused_request_and_a_closed_client_end_the_wait() {
    let mut client = Client::start();
    client.send(call(1, "ask", None)).await;
    let asked = client.receive().await;
    let refusal =
        json!({ "jsonrpc": "2.0", "id": asked["id"], "error": { "code": -1, "message": "no" } });
    client.send(refusal).await;
    let done = client.receive().await;
    assert!(
        done["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Refused")
    );

    client.send(call(2, "ask", None)).await;
    client.receive().await;
    drop(client.to_server);
    let done: Value =
        serde_json::from_str(&client.from_server.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(done["result"], text("Closed", true));
    tokio::time::timeout(Duration::from_secs(5), client.serving)
        .await
        .expect("a waiting request kept the server open")
        .unwrap();
}

#[tokio::test]
async fn a_stateless_client_gets_input_required_and_its_retry_carries_the_answers() {
    let answers = exchange(server(), &[call(1, "ask", Some("2026-07-28"))]).await;
    let first = &answers[0]["result"];
    assert_eq!(first["resultType"], "input_required");
    assert_eq!(first["inputRequests"]["q"]["method"], "elicitation/create");
    assert_eq!(first["requestState"], "round-1");
    assert_eq!(first["_meta"][SERVER_INFO_KEY]["name"], "test");

    let mut retry = call(2, "ask", Some("2026-07-28"));
    retry["params"]["inputResponses"] = json!({ "q": { "action": "decline" } });
    let answers = exchange(server(), &[retry]).await;
    assert_eq!(answers[0]["result"]["resultType"], "complete");
    assert_eq!(
        answers[0]["result"]["content"][0]["text"],
        r#"said "decline" in ?"#
    );
}

#[test]
fn form_elicitation_is_an_empty_object_or_names_form() {
    let can = |capabilities: Value| {
        Call::new("t", Value::Null)
            .with_client_capabilities(capabilities)
            .can_elicit_forms()
    };
    assert!(can(json!({ "elicitation": {} })));
    assert!(can(json!({ "elicitation": { "form": {} } })));
    assert!(!can(json!({ "elicitation": { "url": {} } })));
    assert!(!can(json!({})));
}

#[tokio::test]
async fn a_detached_call_cannot_reach_a_client() {
    let call = Call::new("ask", Value::Null);
    assert_eq!(
        call.peer.request("elicitation/create", json!({})).await,
        Err(PeerError::Closed)
    );
}

#[tokio::test]
async fn the_retry_carries_the_state_the_tool_returned() {
    let mut retry = call(1, "ask", Some("2026-07-28"));
    retry["params"]["inputResponses"] = json!({ "q": { "action": "accept" } });
    retry["params"]["requestState"] = json!("round-1");
    let answers = exchange(server(), &[retry]).await;
    assert_eq!(
        answers[0]["result"]["content"][0]["text"],
        r#"said "accept" in round-1"#
    );
}

#[tokio::test]
async fn a_handler_error_becomes_a_json_rpc_error() {
    let answers = exchange(server(), &[call(1, "nope", None)]).await;
    assert_eq!(answers[0]["error"]["code"], -32602);
    assert_eq!(answers[0]["error"]["message"], "Unknown tool: nope");
}

#[tokio::test]
async fn results_a_client_cannot_use_become_internal_errors() {
    let answers = exchange(
        server(),
        &[
            call(1, "list", None),
            call(2, "list", Some("2026-07-28")),
            call(3, "ask_handshake_only", None),
            call(4, "ask_handshake_only", Some("2026-07-28")),
        ],
    )
    .await;
    assert_eq!(answers[0]["result"], text("test: internal error", true));
    assert_eq!(answers[1]["result"]["isError"], true);
    assert_eq!(answers[1]["result"]["resultType"], "complete");
    assert_eq!(answers[2]["result"], text("test: internal error", true));
    // An empty request list is still a request list: the client gets it.
    assert_eq!(answers[3]["result"]["resultType"], "input_required");
}

#[tokio::test]
async fn a_stateless_ping_is_marked_complete() {
    let mut ping = json!({"jsonrpc":"2.0","id":1,"method":"ping"});
    ping["params"] = meta("2026-07-28");
    let answers = exchange(server(), &[ping]).await;
    assert_eq!(answers[0]["result"]["resultType"], "complete");
}

#[tokio::test]
async fn batches_invalid_utf8_and_methodless_requests_are_refused() {
    let mut input = b"[{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}]\n".to_vec();
    input.extend_from_slice(b"\xff\xfe\n");
    input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":7}\n");
    input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"ping\"}\n");
    let (output, written) = tokio::io::duplex(1 << 16);
    server().serve_on(&input[..], output, Arc::new(Tools)).await;
    let answers = read_all(written).await;
    assert_eq!(answers[0]["error"]["code"], -32600);
    assert_eq!(answers[1]["error"]["code"], -32700);
    assert_eq!(answers[2]["error"]["code"], -32600);
    assert_eq!(answers[2]["id"], 7);
    assert_eq!(
        answers[3]["result"],
        json!({}),
        "reading goes on after bad input"
    );
}

#[tokio::test]
async fn a_string_id_and_a_number_id_are_different_calls() {
    let (mut client, server_in) = tokio::io::duplex(1 << 16);
    let (output, written) = tokio::io::duplex(1 << 16);
    let serving = tokio::spawn(server().serve_on(server_in, output, Arc::new(Tools)));
    let mut slow = call(0, "slow", None);
    slow["id"] = json!("1");
    for message in [
        slow,
        call(1, "hang", None),
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}),
    ] {
        client
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }
    drop(client);
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .unwrap()
        .unwrap();
    let answers = read_all(written).await;
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0]["id"], "1");
}

#[tokio::test]
async fn a_handler_keeping_its_peer_does_not_keep_the_server_open() {
    let answers = tokio::time::timeout(
        Duration::from_secs(5),
        exchange(server(), &[call(1, "keep", None)]),
    )
    .await
    .expect("a kept peer kept the server open");
    assert_eq!(answers[0]["result"], text("kept", false));
}

#[tokio::test]
async fn cancelling_a_call_that_asks_the_client_cancels_the_question_too() {
    let mut client = Client::start();
    client.send(call(1, "ask", None)).await;
    let asked = client.receive().await;
    assert_eq!(asked["method"], "elicitation/create");
    client
        .send(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}))
        .await;
    let told = client.receive().await;
    assert_eq!(told["method"], "notifications/cancelled");
    assert_eq!(told["params"]["requestId"], asked["id"]);
    // A late answer to the forgotten question is ignored, and the server still serves.
    client
        .send(json!({ "jsonrpc": "2.0", "id": asked["id"], "result": { "action": "accept" } }))
        .await;
    client
        .send(json!({"jsonrpc":"2.0","id":2,"method":"ping"}))
        .await;
    let pong = client.receive().await;
    assert_eq!(pong["id"], 2);
}

#[tokio::test]
async fn a_failed_output_ends_the_server() {
    let (output, written) = tokio::io::duplex(64);
    drop(written);
    let (mut client, server_in) = tokio::io::duplex(1 << 16);
    let serving = tokio::spawn(server().serve_on(server_in, output, Arc::new(Tools)));
    let lines = format!(
        "{}\n{}\n",
        call(1, "hang", None),
        json!({"jsonrpc":"2.0","id":2,"method":"ping"})
    );
    client.write_all(lines.as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .expect("the server kept running without an output")
        .unwrap();
    drop(client);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn works_on_a_multi_thread_runtime() {
    let answers = exchange(
        server(),
        &[call(1, "echo", None), call(2, "slow", Some("2026-07-28"))],
    )
    .await;
    assert_eq!(answers.len(), 2);
    assert_eq!(answers[1]["result"]["resultType"], "complete");
}
