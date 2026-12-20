use super::{
    Setup, Upstream, checked_state,
    dial::{CONNECT_LIMIT, headers, read_connect_response, route_hint, upgrade_error},
};
use crate::config::Account;
use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[test]
fn routing_accepts_only_supported_default_and_bounded_state() {
    assert_eq!(
        route_hint("gpt-6.3-astra").unwrap(),
        "model=gpt-6.3-astra;tier=default"
    );
    assert!(route_hint("gpt-6.3-astra;tier=priority").is_err());
    assert!(checked_state("ok").is_some());
    for v in ["", "line\nfeed", "\0", &"a".repeat(8193)] {
        assert!(checked_state(v).is_none());
    }
}

#[test]
fn speculative_headers_are_session_free() {
    let a = Account {
        scope: [1; 32],
        token: "test".into(),
        account: "test".into(),
    };
    let warm = headers(&a, None).unwrap();
    let cold = headers(&a, Some("per-connection")).unwrap();
    for key in ["session_id", "conversation_id"] {
        assert!(!warm.contains_key(key));
        assert_eq!(cold.get(key).unwrap(), "per-connection");
    }
    assert!(warm.get("authorization").unwrap().is_sensitive());
}

#[test]
fn upgrade_rejection_keeps_account_and_http_fallback_distinct() {
    use tokio_tungstenite::tungstenite::Error;
    let status = |code: u16| {
        let response = http::Response::builder().status(code).body(None).unwrap();
        upgrade_error(Error::Http(Box::new(response)))
    };
    assert!(matches!(status(401), Setup::Auth));
    for code in [400, 404, 405, 426, 501, 502, 503, 504] {
        assert!(matches!(status(code), Setup::Http));
    }
    for code in [302, 403, 407, 429, 500] {
        assert!(matches!(status(code), Setup::Unavailable));
    }
}

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let (client, accepted) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    (client.unwrap(), accepted.unwrap().0)
}

#[tokio::test]
async fn proxy_header_split_preserves_next_protocol_bytes() {
    // Force the delimiter to straddle the first peek or the next growth boundary.
    for len in [1025, 1026, 1027, 2049, CONNECT_LIMIT] {
        let mut header = b"HTTP/1.1 200 Connection Established\r\nExample: ".to_vec();
        header.resize(len - 4, b'x');
        header.extend_from_slice(b"\r\n\r\nnext");
        let (mut stream, mut proxy) = tcp_pair().await;
        proxy.write_all(&header).await.unwrap();
        proxy.shutdown().await.unwrap();
        read_connect_response(&mut stream).await.unwrap();
        let mut remaining = Vec::new();
        stream.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b"next");
    }
}

#[tokio::test]
async fn proxy_rejections_do_not_become_upstream_auth_or_retry() {
    for status in [401, 407, 502] {
        let (mut stream, mut proxy) = tcp_pair().await;
        proxy
            .write_all(format!("HTTP/1.1 {status} denied\r\n\r\n").as_bytes())
            .await
            .unwrap();
        proxy.shutdown().await.unwrap();
        assert!(matches!(
            read_connect_response(&mut stream).await,
            Err(Setup::Unavailable)
        ));
    }
}

#[tokio::test]
async fn proxy_rejects_oversize_and_incomplete_headers() {
    let mut oversized = b"HTTP/1.1 200 OK\r\nx: ".to_vec();
    oversized.resize(CONNECT_LIMIT - 3, b'x');
    oversized.extend_from_slice(b"\r\n\r\n");
    let (mut stream, mut proxy) = tcp_pair().await;
    proxy.write_all(&oversized).await.unwrap();
    proxy.shutdown().await.unwrap();
    assert!(matches!(
        read_connect_response(&mut stream).await,
        Err(Setup::Unavailable)
    ));

    let (mut stream, mut proxy) = tcp_pair().await;
    proxy.write_all(b"HTTP/1.1 200 OK\r\n").await.unwrap();
    proxy.shutdown().await.unwrap();
    assert!(matches!(
        read_connect_response(&mut stream).await,
        Err(Setup::Http)
    ));
}

fn sse(chunks: Vec<Bytes>) -> Upstream {
    Upstream::Http {
        body: Box::pin(futures_util::stream::iter(chunks.into_iter().map(Ok))),
        pending: BytesMut::new(),
        offset: 0,
    }
}

#[tokio::test]
async fn sse_fragmented_utf8_comments_and_terminal() {
    let text =
        ":ignored\r\ndata:  \r\nid: 4\ndata: \u{2003}café\u{2003}\r\ndata: ok\n\ndata: [DONE]\r\n";
    let chunks = text
        .as_bytes()
        .iter()
        .map(|b| Bytes::from(vec![*b]))
        .collect();
    let mut upstream = sse(chunks);
    assert_eq!(upstream.next_frame().await.unwrap(), "café");
    assert_eq!(upstream.next_frame().await.unwrap(), "ok");
    assert_eq!(upstream.next_frame().await.unwrap_err(), "missing_terminal");
}

#[tokio::test]
async fn sse_keeps_shared_frame_storage_and_preserves_buffered_data() {
    let pending = BytesMut::from(&b"data: first\r\ndata: second\n"[..]);
    let start = pending.as_ptr().wrapping_add(6);
    let mut stream = Upstream::Http {
        body: Box::pin(futures_util::stream::empty()),
        pending,
        offset: 0,
    };
    let first = stream.next_frame().await.unwrap();
    assert_eq!(first.as_ptr(), start);
    assert_eq!(stream.next_frame().await.unwrap(), "second");
    assert_eq!(first, "first");
    assert_eq!(
        stream.next_frame().await.unwrap_err(),
        "http_truncated_or_oversized"
    );
}

#[tokio::test]
async fn sse_malformed_utf8_and_truncated_frames_fail_closed() {
    let mut bad = sse(vec![Bytes::from_static(b"data: \xff\n")]);
    assert_eq!(bad.next_frame().await.unwrap_err(), "invalid_response");
    let mut incomplete = sse(vec![Bytes::from_static(b"data: no newline")]);
    assert_eq!(
        incomplete.next_frame().await.unwrap_err(),
        "http_truncated_or_oversized"
    );
}

#[tokio::test]
async fn websocket_forwards_text_skips_control_and_rejects_binary() {
    use futures_util::SinkExt;
    use tokio_tungstenite::{
        MaybeTlsStream, WebSocketStream,
        tungstenite::{Message, protocol::Role},
    };
    let (stream, peer) = tcp_pair().await;
    let mut wire = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
    let mut upstream = Upstream::Ws(Box::new(super::Socket {
        inner: WebSocketStream::from_raw_socket(
            MaybeTlsStream::Plain(super::wire::Wire::new(stream)),
            Role::Client,
            None,
        )
        .await,
        turn_state: None,
        transfer: Default::default(),
        compressed: false,
    }));
    wire.send(Message::Ping(Bytes::new())).await.unwrap();
    wire.send(Message::Text("content".into())).await.unwrap();
    wire.send(Message::Binary(Bytes::new())).await.unwrap();
    assert_eq!(upstream.next_frame().await.unwrap(), "content");
    assert_eq!(
        upstream.next_frame().await.unwrap_err(),
        "websocket_closed_or_invalid"
    );
}
#[test]
fn encoding_does_not_carry_a_socket_parent_to_http() {
    let req = serde_json::json!({"type":"response.create","input":[],"previous_response_id":"r"});
    assert_eq!(
        super::Upstream::encode(req.clone(), false),
        Err("http_requires_full_history")
    );
    assert_eq!(
        super::Upstream::encode(req.clone(), true).unwrap(),
        req.to_string()
    );
    let req = serde_json::json!({"type":"response.create","input":[]});
    assert_eq!(
        super::Upstream::encode(req, false).unwrap(),
        r#"{"input":[]}"#
    );
}

#[test]
fn compression_is_optional_and_keeps_frame_and_message_bounds() {
    let plain = super::dial::websocket_config(false);
    assert!(plain.extensions.permessage_deflate.is_none());
    let compressed = super::dial::websocket_config(true);
    assert_eq!(compressed.max_frame_size, Some(super::LIMIT));
    assert_eq!(compressed.max_message_size, Some(super::LIMIT));
    let codec = compressed.extensions.permessage_deflate.unwrap();
    assert!(codec.client_no_context_takeover && codec.server_no_context_takeover);
}

#[tokio::test]
async fn socket_counters_reset_across_owned_turns() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        MaybeTlsStream, WebSocketStream,
        tungstenite::{Message, protocol::Role},
    };
    let (stream, peer) = tcp_pair().await;
    let mut server = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
    let mut socket = super::Socket {
        inner: WebSocketStream::from_raw_socket(
            MaybeTlsStream::Plain(super::wire::Wire::new(stream)),
            Role::Client,
            None,
        )
        .await,
        compressed: false,
        transfer: Default::default(),
        turn_state: None,
    };
    for text in ["abc", "0123456789"] {
        let work = crate::engine::WorkBudget::new();
        let (mut upstream, n) = Upstream::send(socket, text.to_owned(), &work)
            .await
            .unwrap();
        assert_eq!(n, text.len());
        let Upstream::Ws(ref sent) = upstream else {
            unreachable!()
        };
        assert_eq!(sent.transfer().0, (n + 6) as u64);
        assert_eq!(sent.transfer().2, None);
        assert_eq!(
            server.next().await.unwrap().unwrap().into_text().unwrap(),
            text
        );
        server.send(Message::Text("reply".into())).await.unwrap();
        assert_eq!(upstream.next_frame().await.unwrap(), "reply");
        let Upstream::Ws(next) = upstream else {
            unreachable!()
        };
        assert!(next.transfer().2.is_some());
        socket = *next;
    }
}
