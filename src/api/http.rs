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
use tokio::sync::{mpsc, oneshot, watch};

use crate::raft::{NodeId, Proposal, WriteError};
use crate::stm::{IdempotencyKey, KvCommand, KvRequest, RocksDbKvReader, StmError};

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
const LEADER_ONLY_HEADER: &str = "leader-only";

struct Context {
    commands: mpsc::Sender<Proposal<KvRequest>>,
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
    commands: mpsc::Sender<Proposal<KvRequest>>,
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
    if let Err(not_leader) = ensure_leader(ctx, uri) {
        return not_leader.into_response();
    }
    let request = KvRequest {
        idempotency_key,
        command: cmd,
    };
    let (reply, result) = oneshot::channel();
    let proposal = Proposal {
        command: request,
        reply,
    };
    if ctx.commands.send(proposal).await.is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match result.await {
        Ok(Ok(())) => StatusCode::ACCEPTED.into_response(),
        // leadership changed after the check above
        Ok(Err(WriteError::NotLeader)) => match ensure_leader(ctx, uri) {
            Err(not_leader) => not_leader.into_response(),
            Ok(()) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        // raft stopped before it handled the command
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

enum NotLeader {
    NoLeader,
    Redirect(String),
    UnknownAddress(NodeId),
}

impl IntoResponse for NotLeader {
    fn into_response(self) -> Response {
        match self {
            NotLeader::NoLeader => {
                (StatusCode::SERVICE_UNAVAILABLE, "no leader yet").into_response()
            }
            NotLeader::Redirect(location) => Redirect::temporary(&location).into_response(),
            NotLeader::UnknownAddress(leader) => {
                error!("no http address for leader {}", leader);
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }
}

fn ensure_leader(ctx: &Context, uri: &Uri) -> Result<(), NotLeader> {
    let leader = ctx.leader.borrow().clone();
    match leader {
        None => Err(NotLeader::NoLeader),
        Some(leader) if leader == ctx.own_id => Ok(()),
        Some(leader) => {
            let Some(addr) = ctx.nodes.get(&leader) else {
                return Err(NotLeader::UnknownAddress(leader));
            };
            let path = uri.path_and_query().map_or("/", |path| path.as_str());
            Err(NotLeader::Redirect(format!("http://{}{}", addr, path)))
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
    uri: Uri,
    headers: HeaderMap,
    Path(key): Path<String>,
) -> Result<Json<ValueBody>, ReadError> {
    check_leader_only(&ctx, &uri, &headers)?;
    let value = reader(&ctx)?.get(&key)?.ok_or(ReadError::NotFound)?;
    Ok(Json(ValueBody { value }))
}

async fn get_all(
    State(ctx): State<Arc<Context>>,
    uri: Uri,
    headers: HeaderMap,
) -> Result<Json<BTreeMap<String, String>>, ReadError> {
    check_leader_only(&ctx, &uri, &headers)?;
    Ok(Json(reader(&ctx)?.all()?))
}

fn check_leader_only(ctx: &Context, uri: &Uri, headers: &HeaderMap) -> Result<(), ReadError> {
    let Some(value) = headers.get(LEADER_ONLY_HEADER) else {
        return Ok(());
    };
    let leader_only = value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<bool>().ok())
        .ok_or(ReadError::BadLeaderOnly)?;
    if leader_only {
        ensure_leader(ctx, uri)?;
    }
    Ok(())
}

fn reader(ctx: &Context) -> Result<&RocksDbKvReader, ReadError> {
    ctx.reader.as_ref().ok_or(ReadError::NotSupported)
}

enum ReadError {
    NotSupported,
    NotFound,
    BadLeaderOnly,
    NotLeader(NotLeader),
    Stm(StmError),
}

impl From<StmError> for ReadError {
    fn from(err: StmError) -> Self {
        ReadError::Stm(err)
    }
}

impl From<NotLeader> for ReadError {
    fn from(not_leader: NotLeader) -> Self {
        ReadError::NotLeader(not_leader)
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
            ReadError::BadLeaderOnly => {
                let msg = "invalid Leader-Only header: expected true or false";
                (StatusCode::BAD_REQUEST, msg).into_response()
            }
            ReadError::NotLeader(not_leader) => not_leader.into_response(),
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
