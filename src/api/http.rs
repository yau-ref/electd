use std::sync::Arc;
use std::sync::Mutex;

use axum;
use axum::extract::State;
use axum::routing::{get, post};
use tokio;

pub async fn start_http_api(addr: &String, port: u16) -> Result<(), std::io::Error> {
    let state: Arc<Mutex<i32>> = Arc::new(Mutex::new(0));

    let router = axum::Router::new()
        .route("/status", get(status))
        .with_state(state);
    let full_addr = format!("{}:{}", addr, port);
    let listener = tokio::net::TcpListener::bind(full_addr).await?;
    axum::serve(listener, router).await
}

async fn status(state: State<Arc<Mutex<i32>>>) -> String {
    let mut s = state.lock().unwrap();
    *s += 1;
    format!("OK {}", s)
}
