//! Wire-to-WeChat regression tests for Runtime task-completion deliveries.
//! Fixtures follow orchestrator.rs's fast router and Delivery Composer producers.
//! All HTTP endpoints and credentials below are isolated local test fixtures.

use super::{deliver_to_wechat, ContextTokenStore, DirectSender, WeChatDeliveryOutcome};
use crate::morphz_bridge::{BridgeDelivery, MorphzBridge, ReplyContext};
use serde_json::{json, Value};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};
use wechatbot::Credentials;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "morphlink-completion-test-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// One bounded request per server invocation. No HOME state or external service.
fn serve_once(listener: TcpListener, response: Value) -> JoinHandle<(String, Value)> {
    tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                if let Some(offset) = bytes.windows(4).position(|s| s == b"\r\n\r\n") {
                    break offset + 4;
                }
                let mut chunk = [0_u8; 4096];
                let n = stream.read(&mut chunk).await.unwrap();
                assert!(n > 0 && bytes.len() < 64 * 1024);
                bytes.extend_from_slice(&chunk[..n]);
            };
            let headers = std::str::from_utf8(&bytes[..header_end]).unwrap();
            let request_line = headers.lines().next().unwrap().to_string();
            let content_length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                .unwrap_or(0);
            assert!(content_length < 64 * 1024);
            while bytes.len() < header_end + content_length {
                let mut chunk = [0_u8; 4096];
                let n = stream.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&chunk[..n]);
            }
            let body = if content_length == 0 {
                Value::Null
            } else {
                serde_json::from_slice(&bytes[header_end..header_end + content_length]).unwrap()
            };
            let response = response.to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        response.len(), response
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.shutdown().await.unwrap();
            (request_line, body)
        })
        .await
        .expect("local fixture request timed out")
    })
}

fn completion_event(strategy: Option<&str>) -> Value {
    let mut event = json!({
        "sequence": 10,
        "actor": if strategy.is_some() { "Runtime-Delivery" } else { "Agent-Morphz" },
        "topic": "chat/reply",
        "payload": {
            "context_id": "context-test",
            "session_id": "session-a",
            "attempt_id": "delivery_reply_fixture",
            "root_turn_id": "delivery_reply_fixture",
            "thread_kind": "delivery",
            "delivery_kind": "thread_delivery",
            "disposition": "deliver",
            "covers": ["completed-thread-a"],
            "text": "任务完成，这是最终结果。"
        }
    });
    let payload = event["payload"].as_object_mut().unwrap();
    if let Some(strategy) = strategy {
        payload.insert("delivery_strategy".into(), json!(strategy));
        payload.insert("delivery_timer_generation".into(), json!(1));
        payload.insert("result_event_ids".into(), json!(["result-a"]));
        // The fast constructor does not provide thread_id.
        if strategy == "deterministic_batch" {
            payload.insert(
                "covers".into(),
                json!(["completed-thread-a", "completed-thread-b"]),
            );
            payload.insert("result_event_ids".into(), json!(["result-a", "result-b"]));
        }
    } else {
        payload.insert("root_turn_id".into(), json!("delivery_ready_fixture"));
        payload.insert("attempt_id".into(), json!("composer-attempt"));
        payload.insert("thread_id".into(), json!("composer-thread"));
        payload.insert("activation_id".into(), json!("composer-activation"));
    }
    event
}

async fn completion_reaches_wechat(strategy: Option<&str>) {
    let scratch = Scratch::new();
    let runtime = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let runtime_addr = runtime.local_addr().unwrap();
    let base_url = format!("http://{runtime_addr}");
    let bridge = MorphzBridge::test_session(
        &base_url,
        scratch.0.join("sessions.json"),
        "user-a",
        "session-a",
    );
    let event = completion_event(strategy);
    let events = json!({"events": [event]});
    let poll_server = serve_once(runtime, events.clone());
    let mut deliveries = bridge.poll_deliveries().await.unwrap();
    assert!(poll_server
        .await
        .unwrap()
        .0
        .starts_with("GET /api/sessions/session-a/events?"));
    assert_eq!(
        deliveries.len(),
        1,
        "a final reply must not be filtered as progress"
    );
    let delivery = deliveries.pop().unwrap();
    assert!(
        matches!(&delivery, BridgeDelivery::Reply { text, .. } if text == "任务完成，这是最终结果。")
    );
    let reply_context = delivery.reply_context().unwrap().clone();

    let tokens_path = scratch.0.join("tickets.json");
    let tokens = ContextTokenStore::at(tokens_path.clone());
    tokens.remember("user-a", "ctx-old").await.unwrap();
    tokens
        .bind_root_turn("user-a", "inbound-old", "ctx-old")
        .await
        .unwrap();
    // The initiating turn may already have settled before the task completes.
    tokens
        .forget(&ReplyContext::RootTurn("inbound-old".into()))
        .await
        .unwrap();
    tokens.remember("user-a", "ctx-current").await.unwrap();
    tokens
        .bind_root_turn("user-a", "inbound-current", "ctx-current")
        .await
        .unwrap();
    tokens.remember("user-b", "ctx-other-user").await.unwrap();
    // Completion delivery must still work after ticket-store restoration.
    let tokens = ContextTokenStore::at(tokens_path);

    let ilink = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let creds = Credentials {
        token: "test-only-bot-token".into(),
        base_url: format!("http://{}", ilink.local_addr().unwrap()),
        account_id: "test-bot-account".into(),
        user_id: "test-bot-self".into(),
        saved_at: None,
    };
    let creds_path = scratch.0.join("test-credentials.json");
    std::fs::write(&creds_path, serde_json::to_vec(&creds).unwrap()).unwrap();
    let sender = DirectSender::new(creds_path, &creds);
    let send_server = serve_once(ilink, json!({"ret": 0, "message_id": "test-message"}));
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        deliver_to_wechat("test-bot-account", delivery, &tokens, &sender),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        WeChatDeliveryOutcome::Confirmed,
        "completion with a synthetic root must reach the WeChat send path"
    );
    let (request_line, sent) = send_server.await.unwrap();
    assert!(request_line.starts_with("POST /ilink/bot/sendmessage "));
    assert_eq!(sent["msg"]["to_user_id"], "user-a");
    assert_eq!(sent["msg"]["context_token"], "ctx-current");
    assert_eq!(
        sent["msg"]["item_list"][0]["text_item"]["text"],
        "任务完成，这是最终结果。"
    );

    bridge
        .ack_delivered("user-a", "session-a", 10)
        .await
        .unwrap();
    tokens.forget(&reply_context).await.unwrap();
    // Settling a completion must not consume an unrelated pending inbound turn.
    assert_eq!(
        tokens
            .resolve("user-a", &ReplyContext::RootTurn("inbound-current".into()))
            .await
            .unwrap(),
        "ctx-current"
    );
    assert!(tokens
        .resolve("user-with-no-ticket", &reply_context)
        .await
        .is_err());

    // Replay from persisted bridge state: the already-acked event must not resend.
    let reloaded = MorphzBridge::test_session(
        &base_url,
        scratch.0.join("sessions.json"),
        "user-a",
        "session-a",
    );
    let runtime = TcpListener::bind(runtime_addr).await.unwrap();
    let replay_server = serve_once(runtime, events);
    assert!(reloaded.poll_deliveries().await.unwrap().is_empty());
    assert!(replay_server.await.unwrap().0.contains("after_sequence=10"));
}

#[tokio::test]
async fn completion_reply_passthrough_reaches_wechat() {
    completion_reaches_wechat(Some("passthrough")).await;
}

#[tokio::test]
async fn completion_reply_deterministic_batch_reaches_wechat() {
    completion_reaches_wechat(Some("deterministic_batch")).await;
}

#[tokio::test]
async fn completion_reply_composer_reaches_wechat() {
    completion_reaches_wechat(None).await;
}

#[tokio::test]
async fn completion_reply_guards_preserve_ordinary_root_isolation() {
    let scratch = Scratch::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge = MorphzBridge::test_session(
        &format!("http://{}", listener.local_addr().unwrap()),
        scratch.0.join("sessions.json"),
        "user-a",
        "session-a",
    );
    let ordinary =
        json!({"root_turn_id": "inbound-old", "delivery_kind": "turn_reply", "text": "ordinary"});
    let mut cases = vec![
        ordinary,
        json!({"text": "missing root"}),
        json!({"root_turn_id": "unknown-root", "text": "unknown root"}),
    ];
    for (field, bad_value) in [
        ("delivery_kind", json!("turn_reply")),
        ("delivery_kind", Value::Null),
        ("thread_kind", json!("execution")),
        ("thread_kind", Value::Null),
        ("disposition", json!("defer")),
        ("disposition", Value::Null),
    ] {
        let mut payload = completion_event(Some("passthrough"))["payload"].clone();
        payload[field] = bad_value;
        cases.push(payload);
    }
    let mut events: Vec<Value> = cases.into_iter().enumerate().map(|(i, payload)| json!({
        "sequence": i + 1, "actor": "Runtime-Delivery", "topic": "chat/reply", "payload": payload,
    })).collect();
    let mut ready = completion_event(Some("passthrough"));
    ready["sequence"] = json!(100);
    ready["topic"] = json!("chat/thread_completion_ready");
    events.push(ready);
    for (sequence, topic) in [(101, "chat/no_reply"), (102, "chat/runtime_error")] {
        let mut event = completion_event(None);
        event["sequence"] = json!(sequence);
        event["topic"] = json!(topic);
        events.push(event);
    }
    let server = serve_once(listener, json!({"events": events}));
    let deliveries = bridge.poll_deliveries().await.unwrap();
    server.await.unwrap();
    assert_eq!(
        deliveries.len(),
        11,
        "completion-ready is internal, not a second reply"
    );
    let tokens = ContextTokenStore::at(scratch.0.join("tickets.json"));
    tokens
        .bind_root_turn("user-a", "inbound-old", "ctx-old")
        .await
        .unwrap();
    tokens.remember("user-a", "ctx-new").await.unwrap();
    let ordinary_context = deliveries[0].reply_context().unwrap();
    assert_eq!(
        ordinary_context,
        &ReplyContext::RootTurn("inbound-old".into())
    );
    assert_eq!(
        tokens.resolve("user-a", ordinary_context).await.unwrap(),
        "ctx-old"
    );
    for delivery in &deliveries[1..] {
        let context = delivery.reply_context().unwrap();
        assert_ne!(
            context,
            &ReplyContext::Latest,
            "only explicitly classified final completion replies may use the proactive route"
        );
        assert!(tokens.resolve("user-a", context).await.is_err());
    }
    assert!(matches!(&deliveries[9], BridgeDelivery::NoReply { .. }));
    assert!(matches!(
        &deliveries[10],
        BridgeDelivery::RuntimeError { .. }
    ));
}
