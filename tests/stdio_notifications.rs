//! Regression tests for JSON-RPC 2.0 notifications over stdio (issue #110).
//!
//! A request object without an `id` member is a notification: the plugin must
//! execute it and never write a reply. An explicit `"id": null` is still a
//! request and keeps its single reply.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct Run {
    child: Child,
    input: Option<ChildStdin>,
}

impl Run {
    fn spawn() -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_trino-plugin"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn plugin");
        let input = child.stdin.take().unwrap();
        Self {
            child,
            input: Some(input),
        }
    }

    fn send(&mut self, message: Value) {
        let input = self.input.as_mut().expect("stdin open");
        writeln!(input, "{message}").expect("write request");
        input.flush().expect("flush request");
    }

    fn send_raw(&mut self, line: &str) {
        let input = self.input.as_mut().expect("stdin open");
        writeln!(input, "{line}").expect("write request");
        input.flush().expect("flush request");
    }

    /// Close stdin, wait for a clean exit, and return every stdout reply.
    fn finish(mut self) -> Vec<Value> {
        drop(self.input.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.child.try_wait().expect("poll plugin") {
                assert!(status.success(), "plugin exited with {status}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "plugin did not exit after stdin EOF"
            );
            thread::sleep(Duration::from_millis(10));
        }
        let stdout = self.child.stdout.take().expect("stdout piped");
        BufReader::new(stdout)
            .lines()
            .map(|line| serde_json::from_str(&line.expect("stdout line")).expect("json reply"))
            .collect()
    }
}

fn coordinator() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    (listener, host)
}

fn accept(listener: &TcpListener, timeout: Duration) -> TcpStream {
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                return stream;
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(err) => panic!("expected loopback request: {err}"),
        }
    }
}

fn read_request(mut stream: &TcpStream) -> String {
    let mut lines = BufReader::new(&mut stream);
    let mut first = String::new();
    lines.read_line(&mut first).unwrap();
    loop {
        let mut line = String::new();
        if lines.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
    }
    first
}

fn reply(stream: &mut TcpStream, body: &Value) {
    let body = body.to_string();
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

/// Workers run off the stdin reader, so give a notification's side effect time
/// to reach the coordinator before shutting the process down.
fn settle() {
    thread::sleep(Duration::from_millis(300));
}

#[test]
fn notifications_are_executed_silently_and_requests_get_one_reply() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "method": "ping"}));
    run.send(json!({"jsonrpc": "2.0", "method": "unknown_method"}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 42}));

    let replies = run.finish();
    assert_eq!(replies.len(), 1, "unexpected replies: {replies:?}");
    assert_eq!(replies[0]["id"], json!(42));
    assert_eq!(replies[0]["result"], Value::Null);
}

#[test]
fn non_string_methods_are_not_notifications() {
    let mut run = Run::spawn();
    let methods = [json!(null), json!(42), json!(false), json!([]), json!({})];
    for method in &methods {
        run.send(json!({"jsonrpc": "2.0", "method": method}));
    }
    run.send(json!({"jsonrpc": "2.0", "method": "ping"}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 42}));

    let replies = run.finish();
    assert_eq!(replies.len(), methods.len() + 1, "replies: {replies:?}");
    for reply in &replies[..methods.len()] {
        assert_eq!(reply.get("id"), Some(&Value::Null));
        assert_eq!(reply["error"]["code"], json!(-32600), "reply: {reply}");
    }
    assert_eq!(replies[methods.len()]["id"], json!(42));
}

#[test]
fn numeric_string_and_null_ids_each_get_one_reply() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 7}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": "abc"}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": null}));

    let replies = run.finish();
    assert_eq!(replies.len(), 3, "unexpected replies: {replies:?}");
    assert_eq!(replies[0]["id"], json!(7));
    assert_eq!(replies[1]["id"], json!("abc"));
    assert_eq!(replies[2]["id"], Value::Null);
}

#[test]
fn metadata_notification_still_reaches_the_coordinator() {
    let (listener, host) = coordinator();
    let mut run = Run::spawn();
    run.send(json!({
        "jsonrpc": "2.0",
        "method": "get_databases",
        "params": {"params": {"host": host}},
    }));

    let mut request = accept(&listener, Duration::from_secs(5));
    assert!(read_request(&request).starts_with("POST /v1/statement "));
    reply(
        &mut request,
        &json!({"columns":[{"name":"Catalog","type":"varchar"}],"data":[["memory"]]}),
    );
    settle();

    let replies = run.finish();
    assert!(replies.is_empty(), "notification was answered: {replies:?}");
}

#[test]
fn query_notification_still_runs_and_stays_silent() {
    let (listener, host) = coordinator();
    let mut run = Run::spawn();
    run.send(json!({
        "jsonrpc": "2.0",
        "method": "execute_query",
        "params": {"query": "SELECT 1", "params": {"host": host}},
    }));

    let mut request = accept(&listener, Duration::from_secs(5));
    assert!(read_request(&request).starts_with("POST /v1/statement "));
    reply(
        &mut request,
        &json!({
            "id": "q1",
            "columns": [{"name": "x", "type": "integer"}],
            "data": [[1]],
            "stats": {"state": "FINISHED"},
        }),
    );
    settle();

    let replies = run.finish();
    assert!(replies.is_empty(), "notification was answered: {replies:?}");
}

#[test]
fn cancellation_notification_stays_silent() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "params": {"id": 1}}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel"}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "params": {"id": null}}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 9}));

    let replies = run.finish();
    assert_eq!(replies.len(), 1, "unexpected replies: {replies:?}");
    assert_eq!(replies[0]["id"], json!(9));
    assert_eq!(replies[0]["result"], Value::Null);
}

#[test]
fn cancellation_requests_reply_for_numeric_string_and_null_ids() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": 41, "params": {"id": 5}}));
    run.send(
        json!({"jsonrpc": "2.0", "method": "cancel", "id": "cancel-req", "params": {"id": "q-5"}}),
    );
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": null, "params": {"id": 5}}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 42}));

    let replies = run.finish();
    assert_eq!(replies.len(), 4, "unexpected replies: {replies:?}");
    assert_eq!(
        replies[0],
        json!({"jsonrpc": "2.0", "id": 41, "result": {"cancelled": false}})
    );
    assert_eq!(
        replies[1],
        json!({"jsonrpc": "2.0", "id": "cancel-req", "result": {"cancelled": false}})
    );
    assert_eq!(
        replies[2],
        json!({"jsonrpc": "2.0", "id": null, "result": {"cancelled": false}})
    );
    assert_eq!(
        replies[3],
        json!({"jsonrpc": "2.0", "id": 42, "result": null})
    );
}

#[test]
fn cancellation_requests_reject_missing_or_invalid_targets_and_envelopes() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": 1}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": "missing", "params": {}}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": null, "params": {"id": null}}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": 2, "params": [5]}));
    run.send(json!({"jsonrpc": "2.0", "method": "cancel", "id": 3, "params": {"id": true}}));
    run.send(json!({"jsonrpc": "1.0", "method": "cancel", "id": 4, "params": {"id": 5}}));
    run.send(json!({"method": "cancel", "params": {"id": 5}}));
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 5}));

    let replies = run.finish();
    assert_eq!(replies.len(), 8, "unexpected replies: {replies:?}");
    let expected_ids = [json!(1), json!("missing"), Value::Null, json!(2), json!(3)];
    for (reply, expected_id) in replies[..5].iter().zip(expected_ids) {
        assert_eq!(reply.get("id"), Some(&expected_id), "reply: {reply}");
        assert_eq!(reply["error"]["code"], json!(-32602), "reply: {reply}");
    }
    assert_eq!(replies[5]["id"], json!(4));
    assert_eq!(replies[5]["error"]["code"], json!(-32600));
    assert_eq!(replies[6]["id"], Value::Null);
    assert_eq!(replies[6]["error"]["code"], json!(-32600));
    assert_eq!(
        replies[7],
        json!({"jsonrpc": "2.0", "id": 5, "result": null})
    );
}

#[test]
fn cancellation_request_cancels_active_mock_query_and_keeps_ping_responsive() {
    let (listener, host) = coordinator();
    let (get_started_tx, get_started_rx) = std::sync::mpsc::channel();
    let (delete_started_tx, delete_started_rx) = std::sync::mpsc::channel();
    let (release_delete_tx, release_delete_rx) = std::sync::mpsc::channel();
    let (release_page_tx, release_page_rx) = std::sync::mpsc::channel();

    let server = thread::spawn(move || {
        let mut submit = accept(&listener, Duration::from_secs(5));
        assert!(read_request(&submit).starts_with("POST /v1/statement "));
        reply(&mut submit, &json!({"nextUri": "/v1/statement/q/1"}));

        let page = accept(&listener, Duration::from_secs(5));
        assert!(read_request(&page).starts_with("GET /v1/statement/q/1 "));
        get_started_tx.send(()).unwrap();

        let mut cancel = accept(&listener, Duration::from_secs(5));
        assert!(read_request(&cancel).starts_with("DELETE /v1/statement/q/1 "));
        delete_started_tx.send(()).unwrap();

        // Hold DELETE open until the plugin has answered both the cancel
        // request and a subsequent ping.
        release_delete_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("DELETE released after cancel reply and ping");
        write!(
            cancel,
            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();

        release_page_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("page GET released after cancelled query reply");
        drop(page);
    });

    let mut run = Run::spawn();
    let stdout = run.child.stdout.take().expect("stdout piped");
    let (reply_tx, reply_rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let value: Value =
                serde_json::from_str(&line.expect("stdout line")).expect("json reply");
            reply_tx.send(value).expect("deliver reply");
        }
    });

    run.send(json!({
        "jsonrpc": "2.0",
        "id": 42,
        "method": "execute_query",
        "params": {
            "params": {"host": host},
            "query": "SELECT 1",
        },
    }));
    get_started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("query should reach result page poll");

    run.send(json!({
        "jsonrpc": "2.0",
        "id": 99,
        "method": "cancel",
        "params": {"id": 42},
    }));
    delete_started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cancel request should trigger DELETE");

    let cancel_reply = reply_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cancel request should reply while DELETE is pending");
    assert_eq!(
        cancel_reply,
        json!({"jsonrpc": "2.0", "id": 99, "result": {"cancelled": true}})
    );

    // A second cancel request for the same query returns cancelled: false.
    run.send(json!({
        "jsonrpc": "2.0",
        "id": 100,
        "method": "cancel",
        "params": {"id": 42},
    }));
    let duplicate_reply = reply_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("duplicate cancel request should reply");
    assert_eq!(
        duplicate_reply,
        json!({"jsonrpc": "2.0", "id": 100, "result": {"cancelled": false}})
    );

    // Unrelated requests stay responsive while DELETE is still in flight.
    run.send(json!({"jsonrpc": "2.0", "id": 101, "method": "ping"}));
    let ping_reply = reply_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("ping should reply while DELETE is pending");
    assert_eq!(
        ping_reply,
        json!({"jsonrpc": "2.0", "id": 101, "result": null})
    );

    release_delete_tx.send(()).unwrap();
    let query_reply = reply_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cancelled query should reply after DELETE succeeds");
    assert_eq!(query_reply["id"], json!(42));
    assert_eq!(query_reply["error"]["code"], json!(-32800));
    release_page_tx.send(()).unwrap();

    drop(run.input.take());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = run.child.try_wait().expect("poll plugin") {
            assert!(status.success(), "plugin exited with {status}");
            break;
        }
        assert!(Instant::now() < deadline, "plugin did not exit after EOF");
        thread::sleep(Duration::from_millis(10));
    }
    reader.join().expect("stdout reader completes");
    assert!(
        reply_rx.try_recv().is_err(),
        "no extra replies should follow after clean shutdown"
    );
    server.join().expect("mock coordinator completes");
}

#[test]
fn invalid_json_still_produces_a_parse_error() {
    let mut run = Run::spawn();
    run.send_raw("{not json");
    run.send(json!({"jsonrpc": "2.0", "method": "ping", "id": 1}));

    let replies = run.finish();
    assert_eq!(replies.len(), 2, "unexpected replies: {replies:?}");
    assert_eq!(replies[0]["id"], Value::Null);
    assert_eq!(replies[0]["error"]["code"], json!(-32700));
    assert_eq!(replies[1]["id"], json!(1));
}

#[test]
fn a_saturated_metadata_queue_answers_requests_and_stays_silent_for_notifications() {
    let (listener, host) = coordinator();
    let mut run = Run::spawn();

    // Stall the single metadata worker on a coordinator request that is never
    // answered, so the channel fills behind it.
    run.send(json!({
        "jsonrpc": "2.0",
        "method": "get_databases",
        "params": {"params": {"host": host.clone()}},
    }));
    let stalled = accept(&listener, Duration::from_secs(10));
    assert!(read_request(&stalled).starts_with("POST /v1/statement "));

    for _ in 0..40 {
        run.send(json!({
            "jsonrpc": "2.0",
            "method": "get_databases",
            "params": {"params": {"host": host.clone()}},
        }));
    }
    // A request names an id, so it must still be told the worker is busy —
    // even though every notification before it was dropped silently.
    run.send(json!({
        "jsonrpc": "2.0",
        "method": "get_databases",
        "params": {"params": {"host": host.clone()}},
        "id": 64,
    }));
    thread::sleep(Duration::from_millis(500));

    // Unblock: dropping both ends fails the stalled read, and the queued lines
    // fail fast because the listener is gone, so the plugin drains and exits.
    drop(stalled);
    drop(listener);

    let replies = run.finish();
    assert_eq!(
        replies.len(),
        1,
        "a notification must not be answered from a full queue: {replies:?}"
    );
    assert_eq!(replies[0]["id"], json!(64));
    assert_eq!(replies[0]["error"]["code"], json!(-32603));
}

#[test]
fn invalid_request_envelopes_return_invalid_request() {
    let mut run = Run::spawn();
    run.send(json!({"jsonrpc": "2.0", "id": 1, "method": 42}));
    run.send(json!({"jsonrpc": "2.0", "id": 2}));
    run.send(json!({"jsonrpc": "1.0", "id": 3, "method": "ping"}));
    run.send(json!({"id": 4, "method": "ping"}));
    run.send(json!({"jsonrpc": "2.0", "id": 5, "method": "not_supported"}));
    run.send_raw("{not json");

    let replies = run.finish();
    assert_eq!(replies.len(), 6, "replies: {replies:?}");
    for reply in &replies[..4] {
        assert_eq!(reply["error"]["code"], json!(-32600), "reply: {reply}");
    }
    assert_eq!(replies[4]["error"]["code"], json!(-32601));
    assert_eq!(replies[5]["error"]["code"], json!(-32700));
}
