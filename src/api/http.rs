use std::sync::Arc;

use axum;
use axum::extract::{Json, State};
use axum::routing::{get, post};
use serde::Deserialize;
use tokio;
use tokio::sync::mpsc;

use crate::kv::KvCommand;
use crate::types::Event;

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
        .route("/push", post(push))
        .with_state(state);
    let full_addr = format!("{}:{}", addr, port);
    let listener = tokio::net::TcpListener::bind(full_addr).await?;
    axum::serve(listener, router).await
}

async fn push(State(ctx): State<Arc<Context>>, Json(params): Json<SetParams>) -> &'static str {
    let _ = ctx
        .sender
        .send(Event::Command(KvCommand::Set {
            key: params.key,
            value: params.value,
        }))
        .await;
    "OK"
}

async fn status() -> &'static str {
    "OK"
}
