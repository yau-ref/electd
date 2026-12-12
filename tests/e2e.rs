//! End-to-end test: real electd processes that talk over UDP,
//! and a client that uses the HTTP API, like a user does.

use std::error::Error;
use std::fs::{self, File};
use std::io;
use std::net::{TcpListener, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

const NODES: usize = 3;

/// How long to wait for the nodes to start, elect a leader and apply a command
const TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Serialize, Deserialize)]
struct ValueBody {
    value: String,
}

#[derive(Deserialize)]
struct LeaderBody {
    leader_id: Option<String>,
}

#[tokio::test]
async fn put_reaches_state_machine_of_every_node() -> Result<(), Box<dyn Error>> {
    let cluster = Cluster::start()?;

    let client = Client::builder().no_proxy().build()?;

    let nodes = &cluster.nodes;
    let leader = eventually("all nodes to know the same leader", async || {
        agreed_leader(&client, nodes).await
    })
    .await;

    // send to a follower, so the redirect to the leader is tested too
    let follower = nodes
        .iter()
        .find(|node| node.id != leader)
        .expect("only one node is the leader");
    let response = client
        .put(format!("{}/kv/greeting", follower.url))
        .json(&ValueBody {
            value: "hello".to_string(),
        })
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);

    // followers apply the command after the next heartbeat
    for node in nodes {
        let what = format!("{} to apply the put", node.id);
        let value = eventually(&what, async || value_of(&client, node, "greeting").await).await;
        assert_eq!(value, "hello", "wrong value on {}", node.id);
    }
    Ok(())
}

#[tokio::test]
async fn retried_put_is_applied_once() -> Result<(), Box<dyn Error>> {
    let cluster = Cluster::start()?;

    let client = Client::builder().no_proxy().build()?;

    let nodes = &cluster.nodes;
    let leader = eventually("all nodes to know the same leader", async || {
        agreed_leader(&client, nodes).await
    })
    .await;
    // the header must survive the redirect to the leader
    let follower = nodes
        .iter()
        .find(|node| node.id != leader)
        .expect("only one node is the leader");

    let status = put(&client, follower, "k", "v1", Some("key1")).await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_for_value(&client, nodes, "k", "v1").await;

    let status = put(&client, follower, "k", "v2", None).await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_for_value(&client, nodes, "k", "v2").await;

    let status = put(&client, follower, "k", "v1", Some("key1")).await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    // the log keeps the order of writes: once the marker is applied, the retry is handled too
    let status = put(&client, follower, "marker", "done", None).await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_for_value(&client, nodes, "marker", "done").await;

    for node in nodes {
        let value = value_of(&client, node, "k").await;
        assert_eq!(value.as_deref(), Some("v2"), "wrong value on {}", node.id);
    }
    Ok(())
}

#[tokio::test]
async fn too_long_idempotency_key_is_rejected() -> Result<(), Box<dyn Error>> {
    let cluster = Cluster::start()?;

    let client = Client::builder().no_proxy().build()?;

    let node = &cluster.nodes[0];
    let too_long = "k".repeat(65);
    let key = Some(too_long.as_str());
    // the key is checked before the leader, so the node only has to be up
    let status = eventually("the node to answer", async || {
        put(&client, node, "k", "v", key).await.ok()
    })
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    Ok(())
}

async fn put(
    client: &Client,
    node: &Node,
    key: &str,
    value: &str,
    idempotency_key: Option<&str>,
) -> reqwest::Result<StatusCode> {
    let url = format!("{}/kv/{}", node.url, key);
    let body = ValueBody {
        value: value.to_string(),
    };
    let mut request = client.put(url).json(&body);
    if let Some(idempotency_key) = idempotency_key {
        request = request.header("Idempotency-Key", idempotency_key);
    }
    Ok(request.send().await?.status())
}

async fn wait_for_value(client: &Client, nodes: &[Node], key: &str, value: &str) {
    for node in nodes {
        let what = format!("{} to have {}={}", node.id, key, value);
        eventually(&what, async || {
            let current = value_of(client, node, key).await?;
            (current == value).then_some(())
        })
        .await;
    }
}

async fn eventually<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(value) = check().await {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {}", what);
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// The leader, if every node knows one and they all agree.
async fn agreed_leader(client: &Client, nodes: &[Node]) -> Option<String> {
    let mut leaders = Vec::new();
    for node in nodes {
        leaders.push(leader_of(client, node).await?);
    }
    leaders.dedup();
    match leaders.as_slice() {
        [leader] => Some(leader.clone()),
        _ => None,
    }
}

/// The leader this node knows, None if it knows none or does not answer yet.
async fn leader_of(client: &Client, node: &Node) -> Option<String> {
    let url = format!("{}/leader", node.url);
    let response = client.get(url).send().await.ok()?;
    let body: LeaderBody = response.json().await.ok()?;
    body.leader_id
}

/// The value in the state machine of this node, None if it has no value yet.
async fn value_of(client: &Client, node: &Node, key: &str) -> Option<String> {
    let url = format!("{}/kv/{}", node.url, key);
    let response = client.get(url).send().await.ok()?;
    // 404 until the node applies the command
    let body: ValueBody = response.error_for_status().ok()?.json().await.ok()?;
    Some(body.value)
}

/// One electd process.
struct Node {
    id: String,
    /// Base url of the HTTP API
    url: String,
    process: Child,
}

/// electd processes with one temp dir for their config, data and logs.
/// Dropping it kills the processes, also when the test fails.
struct Cluster {
    dir: TempDir,
    nodes: Vec<Node>,
}

impl Cluster {
    fn start() -> io::Result<Self> {
        let dir = tempfile::tempdir()?;
        let ports = free_ports()?;
        write_config(dir.path(), &ports)?;

        let mut cluster = Cluster {
            dir,
            nodes: Vec::new(),
        };
        for (index, (_, http_port)) in ports.into_iter().enumerate() {
            let id = format!("node{}", index);
            let log = File::create(cluster.log_path(&id))?;
            let process = Command::new(env!("CARGO_BIN_EXE_electd"))
                // electd reads config.toml from its current dir
                .current_dir(cluster.dir.path())
                // all nodes share config.toml, the id comes from the environment
                .env("ELECTD_ID", &id)
                .stdout(Stdio::null())
                // the logger writes to stderr
                .stderr(log)
                .spawn()?;
            // added one by one, so drop kills the started ones if a later spawn fails
            cluster.nodes.push(Node {
                id,
                url: format!("http://127.0.0.1:{}", http_port),
                process,
            });
        }
        Ok(cluster)
    }

    fn log_path(&self, id: &str) -> PathBuf {
        self.dir.path().join(format!("{}.log", id))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            let _ = node.process.kill();
            let _ = node.process.wait();
        }
        // cargo test shows this output only when the test fails
        for node in &self.nodes {
            let log = fs::read_to_string(self.log_path(&node.id)).unwrap_or_default();
            eprintln!("===== log of {} =====\n{}", node.id, log);
        }
    }
}

/// Free (raft, http) ports for each node: binding to port 0 lets the OS pick one.
/// The sockets close on return, a moment before electd binds the same ports.
fn free_ports() -> io::Result<Vec<(u16, u16)>> {
    // all sockets stay open until the end, so no port is picked twice
    let mut sockets = Vec::new();
    let mut ports = Vec::new();
    for _ in 0..NODES {
        let raft = UdpSocket::bind("127.0.0.1:0")?;
        let http = TcpListener::bind("127.0.0.1:0")?;
        ports.push((raft.local_addr()?.port(), http.local_addr()?.port()));
        sockets.push((raft, http));
    }
    Ok(ports)
}

/// One config.toml for all nodes, without an id: each node gets it from ELECTD_ID.
fn write_config(dir: &Path, ports: &[(u16, u16)]) -> io::Result<()> {
    let mut config = String::new();
    // relative to the current dir of electd, which is `dir`
    config.push_str("data_dir = \"data\"\n");
    config.push_str("log_storage = \"rocksdb\"\n");
    config.push_str("stm_backend = \"rocksdb\"\n");
    config.push_str("election_timeout_min_ms = 150\n");
    config.push_str("election_timeout_max_ms = 300\n");
    config.push_str("heartbeat_ms = 50\n");
    for (index, (raft, http)) in ports.iter().enumerate() {
        config.push_str(&format!("\n[nodes.node{}]\n", index));
        config.push_str("addr = \"127.0.0.1\"\n");
        config.push_str(&format!("raft = {}\nhttp = {}\n", raft, http));
    }
    fs::write(dir.join("config.toml"), config)
}
