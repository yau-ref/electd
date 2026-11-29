use serde::{Deserialize, Serialize};

use super::types::Term;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entry<C> {
    pub term: Term,
    pub payload: Payload<C>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Payload<C> {
    // Created by Raft itself (e.g. by a new leader), not applied to the state machine
    Noop,
    // Client command, applied to the state machine once committed
    Command(C),
}

impl<C> Payload<C> {
    pub fn into_command(self) -> Option<C> {
        match self {
            Payload::Command(cmd) => Some(cmd),
            Payload::Noop => None,
        }
    }
}
