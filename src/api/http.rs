use std::sync::Arc;

use axum;
use axum::extract::{Json, State};
use axum::routing::{get, post};
use serde::Deserialize;
use tokio;
use tokio::sync::mpsc;

use crate::kv::KvCommand;
use crate::types::{Event, RaftMsg};

struct Context {
    sender: mpsc::Sender<Event<KvCommand>>,
}

#[derive(Deserialize)]
struct SetParams {
    key: String,
    value: String,
}

pub async fn start_http_api(
    addr: &String,
    port: u16,
    sender: mpsc::Sender<Event<KvCommand>>,
) -> Result<(), std::io::Error> {
    let state = Arc::new(Context { sender });

    let router = axum::Router::new()
        .route("/status", get(status))
        .route("/voteresponse", post(message))
        .route("/set", post(set))
        .with_state(state);
    let full_addr = format!("{}:{}", addr, port);
    let listener = tokio::net::TcpListener::bind(full_addr).await?;
    axum::serve(listener, router).await
}

async fn message(State(ctx): State<Arc<Context>>, body: String) -> String {
    let _ = ctx
        .sender
        .send(Event::Msg(RaftMsg::VoteRequest {
            candidate_id: "123".to_string(),
            term: 0,
        }))
        .await;
    format!("Received {}", body)
}

async fn set(State(ctx): State<Arc<Context>>, Json(params): Json<SetParams>) -> &'static str {
    let _ = ctx
        .sender
        .send(Event::Command(KvCommand::Set {
            key: params.key,
            value: params.value,
        }))
        .await;
    "ok"
}

async fn status() -> &'static str {
    "OK"
}
