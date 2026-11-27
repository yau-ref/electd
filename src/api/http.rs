use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Json, State};
use axum::routing::{get, post};
use serde::Deserialize;
use tokio::sync::mpsc;

use crate::kv::KvCommand;

struct Context {
    sender: mpsc::Sender<KvCommand>,
}

#[derive(Deserialize)]
struct SetParams {
    key: String,
    value: String,
}

pub async fn start_http_api(
    addr: SocketAddr,
    sender: mpsc::Sender<KvCommand>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), std::io::Error> {
    let state = Arc::new(Context { sender });

    let router = axum::Router::new()
        .route("/status", get(status))
        .route("/push", post(push))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}

async fn push(State(ctx): State<Arc<Context>>, Json(params): Json<SetParams>) -> &'static str {
    let _ = ctx
        .sender
        .send(KvCommand::Set {
            key: params.key,
            value: params.value,
        })
        .await;
    "OK"
}

async fn status() -> &'static str {
    "OK"
}
