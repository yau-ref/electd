use std::collections::HashMap;

use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogStorageKind {
    Mem,
    RocksDb,
}

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    // each node keeps its data in `<data_dir>/<id>`
    pub data_dir: String,
    pub log_storage: LogStorageKind,
    pub http_api_port: u16,
    pub id: String,
    pub nodes: HashMap<String, String>,
}

impl ElectdConfig {
    pub fn peers(&self) -> impl Iterator<Item = (&String, &String)> {
        self.nodes
            .iter()
            .filter(|(node_id, _)| **node_id != self.id)
    }
}
