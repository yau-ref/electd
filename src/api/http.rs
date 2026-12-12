use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Json, Path, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use log::error;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};

use crate::raft::NodeId;
use crate::stm::{IdempotencyKey, KvCommand, KvRequest, RocksDbKvReader, StmError};

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

struct Context {
    commands: mpsc::Sender<KvRequest>,
    // None when the state machine cannot be read (stm_backend = "log")
    reader: Option<RocksDbKvReader>,
    leader: watch::Receiver<Option<NodeId>>,
    own_id: NodeId,
    nodes: HashMap<NodeId, String>,
}

/// PUT body and GET response for one key
#[derive(Serialize, Deserialize)]
struct ValueBody {
    value: String,
}

#[derive(Serialize)]
struct LeaderBody {
    leader_id: Option<NodeId>,
}

pub async fn start_http_api(
    addr: SocketAddr,
    commands: mpsc::Sender<KvRequest>,
    reader: Option<RocksDbKvReader>,
    leader: watch::Receiver<Option<NodeId>>,
    own_id: NodeId,
    nodes: HashMap<NodeId, String>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), std::io::Error> {
    let state = Arc::new(Context {
        commands,
        reader,
        leader,
        own_id,
        nodes,
    });

    let router = axum::Router::new()
        .route("/status", get(status))
        .route("/leader", get(get_leader))
        .route("/kv", get(get_all))
        .route(
            "/kv/{key}",
            get(get_value).put(set_value).delete(delete_value),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}

async fn set_value(
    State(ctx): State<Arc<Context>>,
    uri: Uri,
    headers: HeaderMap,
    Path(key): Path<String>,
    Json(body): Json<ValueBody>,
) -> Response {
    let cmd = KvCommand::Set {
        key,
        value: body.value,
    };
    submit(&ctx, &uri, &headers, cmd).await
}

async fn delete_value(
    State(ctx): State<Arc<Context>>,
    uri: Uri,
    headers: HeaderMap,
    Path(key): Path<String>,
) -> Response {
    submit(&ctx, &uri, &headers, KvCommand::Delete { key }).await
}

async fn submit(ctx: &Context, uri: &Uri, headers: &HeaderMap, cmd: KvCommand) -> Response {
    let idempotency_key = match idempotency_key(headers) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let leader = ctx.leader.borrow().clone();
    match leader {
        None => (StatusCode::SERVICE_UNAVAILABLE, "no leader yet").into_response(),
        Some(leader) if leader != ctx.own_id => {
            let Some(addr) = ctx.nodes.get(&leader) else {
                error!("no http address for leader {}", leader);
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            let path = uri.path_and_query().map_or("/", |path| path.as_str());
            let location = format!("http://{}{}", addr, path);
            Redirect::temporary(&location).into_response()
        }
        Some(_) => {
            let request = KvRequest {
                idempotency_key,
                command: cmd,
            };
            match ctx.commands.send(request).await {
                Ok(()) => StatusCode::ACCEPTED.into_response(),
                Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            }
        }
    }
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<IdempotencyKey>, Response> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY_HEADER) else {
        return Ok(None);
    };
    let key = value
        .to_str()
        .map_err(bad_idempotency_key)?
        .parse::<IdempotencyKey>()
        .map_err(bad_idempotency_key)?;
    Ok(Some(key))
}

fn bad_idempotency_key(err: impl Display) -> Response {
    let msg = format!("invalid Idempotency-Key header: {}", err);
    (StatusCode::BAD_REQUEST, msg).into_response()
}

async fn get_value(
    State(ctx): State<Arc<Context>>,
    Path(key): Path<String>,
) -> Result<Json<ValueBody>, ReadError> {
    let value = reader(&ctx)?.get(&key)?.ok_or(ReadError::NotFound)?;
    Ok(Json(ValueBody { value }))
}

async fn get_all(
    State(ctx): State<Arc<Context>>,
) -> Result<Json<BTreeMap<String, String>>, ReadError> {
    Ok(Json(reader(&ctx)?.all()?))
}

fn reader(ctx: &Context) -> Result<&RocksDbKvReader, ReadError> {
    ctx.reader.as_ref().ok_or(ReadError::NotSupported)
}

enum ReadError {
    NotSupported,
    NotFound,
    Stm(StmError),
}

impl From<StmError> for ReadError {
    fn from(err: StmError) -> Self {
        ReadError::Stm(err)
    }
}

impl IntoResponse for ReadError {
    fn into_response(self) -> Response {
        match self {
            ReadError::NotSupported => {
                let msg = "this stm backend cannot be read";
                (StatusCode::NOT_IMPLEMENTED, msg).into_response()
            }
            ReadError::NotFound => StatusCode::NOT_FOUND.into_response(),
            ReadError::Stm(err) => {
                error!("stm read failed: {}", err);
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }
}

async fn get_leader(State(ctx): State<Arc<Context>>) -> Json<LeaderBody> {
    let leader_id = ctx.leader.borrow().clone();
    Json(LeaderBody { leader_id })
}

async fn status() -> &'static str {
    "OK"
}
