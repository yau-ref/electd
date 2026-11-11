use std::ops::Index;

use super::*;

impl Leader {
    pub(super) fn act<S: LogStorage>(
        self,
        raft: &mut Raft<S>,
        event: Event,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        match event {
            Event::Tick => self.on_tick(raft),
            Event::Msg(RaftMsg::AppendResponse {
                sender, log_length, ..
            }) => {
                info!("Received AppendResponse {} {}", sender, log_length);
                raft.sent_length.insert(sender, log_length);
                (NodeRaftState::Leader(self), vec![])
            }
            Event::Msg(_) => (NodeRaftState::Leader(self), vec![]),
            Event::Command(cmd) => self.on_command(raft, cmd),
        }
    }

    fn on_tick<S: LogStorage>(self, raft: &mut Raft<S>) -> (NodeRaftState, Vec<NodeOutput>) {
        // todo: move this ti fn replicate log
        // todo: use sent_lengt
        let append_request = RaftMsg::AppendRequest(AppendRequest {
            leader_id: raft.own_id.clone(),
            term: self.term,
            prev_log_index: 0,
            prev_log_term: self.term, // todo: log term should be separate entity
            commit_index: 0,
            log_entries: vec![], // send actual log entries
        });
        (
            NodeRaftState::Leader(self),
            vec![NodeOutput::All(append_request)],
        )
    }

    fn on_command<S: LogStorage>(
        self,
        raft: &Raft<S>,
        cmd: AppCommand,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        info!("Received cmd {:?}", cmd);
        match cmd {
            AppCommand::Put { key, value } => {
                let append = RaftMsg::AppendRequest(AppendRequest {
                    leader_id: raft.own_id.clone(),
                    term: self.term,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    commit_index: 0,
                    log_entries: vec![Entry::Set {
                        term: self.term,
                        key: key,
                        value: value,
                    }],
                });
                let append = NodeOutput::All(append);
                (NodeRaftState::Leader(self), vec![append])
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
        let (mut raft, _) = test_raft(2);
        let (new_state, out) = Leader { term: 0 }.act(&mut raft, Event::Tick);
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
