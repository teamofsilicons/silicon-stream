#![cfg(feature = "notifications")]
#![allow(clippy::unwrap_used)]
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocketUpgrade},
    },
    routing::get,
};
use serde_json::{Value, json};
use silicon_stream::{Uuid, notifications::InvitationReceiver};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

async fn server() -> (String, tokio::task::JoinHandle<()>) {
    let count = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route("/v1/ws", get(|State(count): State<Arc<AtomicUsize>>, ws: WebSocketUpgrade| async move {
        ws.on_upgrade(move |mut socket| async move {
            let id = format!("recv_{}",count.fetch_add(1,Ordering::SeqCst));
            socket.send(Message::Text(json!({"op":"ready","session_id":id,"receiver_id":id,"protocol":"v1"}).to_string().into())).await.unwrap();
            let Some(Ok(Message::Text(register))) = socket.recv().await else { return };
            let register: Value = serde_json::from_str(&register).unwrap();
            assert_eq!(register["op"],"register");
            assert!(register["app_ids"].as_array().unwrap().is_empty());
            assert_eq!(register["session_token"],"test-only-ting-token");
            let account = Uuid::from_u128(1).to_string();
            socket.send(Message::Text(json!({"op":"registered","request_id":register["request_id"],"session_id":id,"for":account,"app_ids":[]}).to_string().into())).await.unwrap();
            let make = |kind: &str, receiver: Option<&str>, user: &str| json!({"id":Uuid::new_v4(),"type":kind,"for":user,"session_id":receiver,"data":{"room_id":Uuid::from_u128(2)}});
            socket.send(Message::Text(json!({"op":"tings","session_id":id,"tings":[
                make("dm.messageReceived",None,&account),
                make("silicon-stream.roomInvitation",Some("recv_other"),&account),
                make("silicon-stream.roomInvitation",None,"wrong_account"),
                make("silicon-stream.roomInvitation",Some(&id),&account),
                make("silicon-stream.roomInvitation",None,&account)
            ]}).to_string().into())).await.unwrap();
            // Handle control frames until the receiver goes away.
            while let Some(Ok(msg)) = socket.recv().await {
                if let Message::Ping(payload) = msg { let _ = socket.send(Message::Pong(payload)).await; }
            }
        })
    })).with_state(count);
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", tcp.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(tcp, app).await.unwrap();
    });
    (origin, task)
}

#[tokio::test]
async fn same_account_receivers_have_distinct_addresses_and_filter_wrong_targets() {
    let (origin, task) = server().await;
    let mut first = InvitationReceiver::connect(
        &origin,
        "test-only-ting-token",
        Uuid::from_u128(1),
        "silicon-stream",
    )
    .await
    .unwrap();
    let mut second = InvitationReceiver::connect(
        &origin,
        "test-only-ting-token",
        Uuid::from_u128(1),
        "silicon-stream",
    )
    .await
    .unwrap();
    assert_ne!(first.session_id(), second.session_id());
    for receiver in [&mut first, &mut second] {
        let event = tokio::time::timeout(Duration::from_secs(2), receiver.next_invitation())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event["session_id"], receiver.session_id());
        let broadcast = receiver.next_invitation().await.unwrap();
        assert!(broadcast["session_id"].is_null());
    }
    drop(first);
    drop(second);
    task.abort();
}

#[tokio::test]
async fn mismatched_ting_login_is_refused_before_receiving() {
    let (origin, task) = server().await;
    let result = InvitationReceiver::connect(
        &origin,
        "test-only-ting-token",
        Uuid::from_u128(99),
        "silicon-stream",
    )
    .await;
    assert!(matches!(result,Err(error) if error.code == "account_mismatch"));
    task.abort();
}
