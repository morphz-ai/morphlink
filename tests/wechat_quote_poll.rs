use serde_json::{json, Value};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener, time::{timeout, Duration}};
use wechatbot::{protocol::ILinkClient, types::ContentType, IncomingMessage};

fn message(id: &str, text: &str) -> Value {
    json!({"from_user_id":"fixture-user", "to_user_id":"fixture-bot",
        "client_id":id, "create_time_ms":1, "message_type":1,
        "message_state":2, "context_token":"fixture-context",
        "item_list":[{"type":1,"text_item":{"text":text}}]})
}

#[tokio::test]
async fn legal_voice_quote_is_preserved_across_mock_poll_rounds() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut quoted = message("one", "reply to voice");
            quoted["item_list"][0]["ref_msg"] = json!({
                "title":"voice", "svr_id":"9007199254740993",
                "message_item":{"type":3,"voice_item":{"text":"preview","playtime":1200}}
            });
            for (expected, next, msg) in [("", "c1", quoted), ("c1", "c2", message("two", "next")), ("c2", "c3", message("three", "last"))] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let (end, size) = loop {
                    if let Some(pos) = buf.windows(4).position(|b| b == b"\r\n\r\n") {
                        let head = std::str::from_utf8(&buf[..pos]).unwrap();
                        assert!(head.starts_with("POST /ilink/bot/getupdates HTTP/1.1\r\n"));
                        let size = head.lines().filter_map(|line| line.split_once(':'))
                            .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                            .unwrap().1.trim().parse::<usize>().unwrap();
                        break (pos + 4, size);
                    }
                    assert!(buf.len() < 8192);
                    assert!(stream.read_buf(&mut buf).await.unwrap() > 0);
                };
                while buf.len() < end + size {
                    assert!(stream.read_buf(&mut buf).await.unwrap() > 0);
                }
                let body: Value = serde_json::from_slice(&buf[end..end + size]).unwrap();
                assert_eq!(body["get_updates_buf"], expected);
                let reply = json!({"ret":0,"get_updates_buf":next,"msgs":[msg]}).to_string();
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", reply.len(), reply).as_bytes()).await.unwrap();
            }
        });
        let client = ILinkClient::new();
        let mut cursor = String::new();
        for (index, (text, id)) in [("reply to voice", "one"), ("next", "two"), ("last", "three")].into_iter().enumerate() {
            let updates = client.get_updates(&base, "fixture-token", &cursor).await.unwrap();
            assert_eq!(updates.msgs.len(), 1);
            assert_eq!(updates.msgs[0].client_id, id);
            let incoming = IncomingMessage::from_wire(&updates.msgs[0]).unwrap();
            assert_eq!(incoming.text, text);
            if index == 0 {
                let quote = incoming.quoted.expect("voice quote must not be discarded");
                assert_eq!(quote.message_id.as_deref(), Some("9007199254740993"));
                assert!(matches!(quote.content_type, Some(ContentType::Voice)));
                let voice = incoming.raw.item_list[0]
                    .ref_msg.as_ref().and_then(|reference| reference.message_item.as_deref())
                    .and_then(|item| item.voice_item.as_ref())
                    .expect("inline voice preview must be preserved in the wire message");
                assert_eq!(voice.text.as_deref(), Some("preview"));
                assert_eq!(voice.playtime, Some(1200));
            }
            cursor = updates.get_updates_buf;
            assert_eq!(cursor, format!("c{}", index + 1));
        }
        server.await.unwrap();
    }).await.expect("mock poll did not complete");
}
