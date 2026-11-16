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
