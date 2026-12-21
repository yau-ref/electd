use std::collections::HashMap;

use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogStorageKind {
    Mem,
    RocksDb,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StmBackend {
    RocksDb,
    Log,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeAddrs {
    pub addr: String,
    pub raft: u16,
    pub http: u16,
}

impl NodeAddrs {
    pub fn raft_addr(&self) -> String {
        format!("{}:{}", self.addr, self.raft)
    }

    pub fn http_addr(&self) -> String {
        format!("{}:{}", self.addr, self.http)
    }
}

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    // each node keeps its data in `<data_dir>/<id>`
    pub data_dir: String,
    pub log_storage: LogStorageKind,
    pub stm_backend: StmBackend,
    pub id: String,
    pub nodes: HashMap<String, NodeAddrs>,
    // the election timeout is picked at random between min and max
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_ms: u64,
    pub write_timeout_ms: u64,
}

impl ElectdConfig {
    pub fn peers(&self) -> impl Iterator<Item = (&String, &NodeAddrs)> {
        self.nodes
            .iter()
            .filter(|(node_id, _)| **node_id != self.id)
    }
}
