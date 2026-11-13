use std::ops::Index;

use log::debug;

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
                debug!("Received AppendResponse {} {}", sender, log_length);
                raft.sent_length.insert(sender, log_length);
                (NodeRaftState::Leader(self), vec![])
            }
            Event::Msg(_) => (NodeRaftState::Leader(self), vec![]),
            Event::Command(cmd) => self.on_command(raft, cmd),
        }
    }

    fn on_tick<S: LogStorage>(self, raft: &mut Raft<S>) -> (NodeRaftState, Vec<NodeOutput>) {
        let msgs = self.replicate_log(raft);
        (NodeRaftState::Leader(self), msgs)
    }

    fn replicate_log<S: LogStorage>(&self, raft: &mut Raft<S>) -> Vec<NodeOutput> {
        raft.sent_length
            .iter()
            .map(|(peer_id, log_length)| {
                let log_entries = raft.log_storage.entries(*log_length);

                let (prev_log_index, prev_log_term) =
                    match raft.log_storage.term(log_length.saturating_sub(1)) {
                        Some(term) => (log_length.saturating_sub(1), term),
                        None => {
                            let len = raft.log_storage.len();
                            (len, raft.log_storage.term(len.saturating_sub(1)).unwrap_or(0))
                        }
                    };

                NodeOutput::One((
                    peer_id.clone(),
                    RaftMsg::AppendRequest(AppendRequest {
                        leader_id: raft.own_id.clone(),
                        term: self.term,
                        // todo: here need to substitude values for this peer
                        prev_log_index,
                        prev_log_term,
                        commit_index: 0,
                        log_entries,
                    }),
                ))
            })
            .collect()
    }

    fn on_command<S: LogStorage>(
        self,
        raft: &mut Raft<S>,
        cmd: AppCommand,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        match cmd {
            AppCommand::Put { key, value } => {
                let entry = Entry::Set {
                    term: self.term,
                    key,
                    value,
                };
                raft.log_storage.append(entry);

                let msgs = self.replicate_log(raft);
                (NodeRaftState::Leader(self), msgs)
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

        // todo: there should be easier way to macke this check
        assert_eq!(out.len(), raft.peers.len());
        for expected_peer_id in &raft.peers {
            assert!(out.iter().any(|output| matches!(
                output,
                NodeOutput::One((peer_id, RaftMsg::AppendRequest(AppendRequest {
                    leader_id,
                    term: message_term,
                    ..
                }))) if peer_id == expected_peer_id && leader_id == "node0" && *message_term == term
            )));
        }
    }

    #[test]
    fn leader_sets_sent_length_on_append_response() {
        let term = 1;
        let (mut raft, _) = test_raft(2);

        let (new_state, out) = Leader { term }.act(
            &mut raft,
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".to_string(),
                term,
                accepted: true,
                log_length: 3,
            }),
        );

        assert_eq!(new_state, NodeRaftState::Leader(Leader { term }));
        assert!(out.is_empty());
        assert_eq!(raft.sent_length.get("node1"), Some(&3));
        // other peers keep their value
        assert_eq!(raft.sent_length.get("node2"), Some(&0));

        let (_, out) = Leader { term }.act(
            &mut raft,
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node2".to_string(),
                term,
                accepted: true,
                log_length: 1,
            }),
        );

        assert!(out.is_empty());
        assert_eq!(raft.sent_length.get("node1"), Some(&3));
        assert_eq!(raft.sent_length.get("node2"), Some(&1));
    }
}
