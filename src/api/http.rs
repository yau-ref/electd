use axum;
use axum::routing::{get, post};
use tokio;

pub async fn start_http_api(addr: &String, port: u16) -> Result<(), std::io::Error> {
    let router = axum::Router::new().route("/status", get(status));
    let full_addr = format!("{}:{}", addr, port);
    let listener = tokio::net::TcpListener::bind(full_addr).await?;
    axum::serve(listener, router).await
}

async fn status() -> &'static str {
    "OK"
}
