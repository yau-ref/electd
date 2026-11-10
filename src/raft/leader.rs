use super::*;

impl Raft {
    pub fn act_leader(&self, term: Term, event: Event) -> (NodeRaftState, Vec<NodeOutput>) {
        match event {
            Event::Tick => {
                let append_request = RaftMsg::AppendRequest {
                    leader_id: self.own_id.clone(),
                    term: term,
                    prev_log_index: 0,
                    prev_log_term: term, // todo: log term should be separate entity
                    commit_index: 0,
                    entries: self.entries.entries.clone(), // do not send all entries
                };
                (
                    self.become_leader(term),
                    vec![NodeOutput::All(append_request)],
                )
            }
            Event::Msg(msg @ RaftMsg::AppendResponse { .. }) => {
                info!("Received AppendResponse {:?}", msg);
                (self.become_leader(term), vec![])
            }
            Event::Msg(_) => (self.become_leader(term), vec![]),
            Event::Command(cmd) => {
                info!("Received cmd {:?}", cmd);
                match cmd {
                    AppCommand::Put { key, value } => {
                        let append = RaftMsg::AppendRequest {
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
                        };
                        let append = NodeOutput::All(append);
                        (self.become_leader(term), vec![append])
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
    use crate::stm::NodeRaftState;
    use crate::types::{Event, RaftMsg};

    #[test]
    fn leader_on_tick_sends_heartbeat() {
        let term = 0;
        let (raft, _) = test_raft(2);
        let (new_state, out) = raft.act_leader(0, Event::Tick);
        let expected_state = NodeRaftState::Leader { term: term };
        // stay in leader state
        assert_eq!(new_state, expected_state);
        // send exactly one heartbeat to others
        assert!(matches!(
            out.as_slice(),
            [NodeOutput::All(RaftMsg::AppendRequest {
                leader_id,
                term: message_term,
                ..
            })] if leader_id == "node0" && *message_term == term
        ))
    }
}
