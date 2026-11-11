use super::*;

impl Raft {
    pub fn act_leader(&self, state: Leader, event: Event) -> (NodeRaftState, Vec<NodeOutput>) {
        let term = state.term;
        match event {
            Event::Tick => {
                let append_request = RaftMsg::AppendRequest(AppendRequest {
                    leader_id: self.own_id.clone(),
                    term: term,
                    prev_log_index: 0,
                    prev_log_term: term, // todo: log term should be separate entity
                    commit_index: 0,
                    entries: self.entries.entries.clone(), // do not send all entries
                });
                (
                    NodeRaftState::Leader(state),
                    vec![NodeOutput::All(append_request)],
                )
            }
            Event::Msg(msg @ RaftMsg::AppendResponse { .. }) => {
                info!("Received AppendResponse {:?}", msg);
                (NodeRaftState::Leader(state), vec![])
            }
            Event::Msg(_) => (NodeRaftState::Leader(state), vec![]),
            Event::Command(cmd) => {
                info!("Received cmd {:?}", cmd);
                match cmd {
                    AppCommand::Put { key, value } => {
                        let append = RaftMsg::AppendRequest(AppendRequest {
                            leader_id: self.own_id.clone(),
                            term,
                            prev_log_index: 0,
                            prev_log_term: 0,
                            commit_index: 0,
                            entries: vec![Entry::Set {
                                term: term,
                                key: key,
                                value: value,
                            }],
                        });
                        let append = NodeOutput::All(append);
                        (NodeRaftState::Leader(state), vec![append])
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::NodeOutput;
    use crate::raft::test_utils::test_raft;
    use crate::stm::{Leader, NodeRaftState};
    use crate::types::{AppendRequest, Event, RaftMsg};

    #[test]
    fn leader_on_tick_sends_heartbeat() {
        let term = 0;
        let (raft, _) = test_raft(2);
        let (new_state, out) = raft.act_leader(Leader { term: 0 }, Event::Tick);
        let expected_state = NodeRaftState::Leader(Leader { term: term });
        // stay in leader state
        assert_eq!(new_state, expected_state);
        // send exactly one heartbeat to others
        assert!(matches!(
            out.as_slice(),
            [NodeOutput::All(RaftMsg::AppendRequest(AppendRequest {
                leader_id,
                term: message_term,
                ..
            }))] if leader_id == "node0" && *message_term == term
        ))
    }
}
