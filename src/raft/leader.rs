use log::debug;

use super::*;

impl Leader {
    pub(super) fn act<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
        event: Event<C>,
    ) -> (NodeRaftState, Vec<NodeOutput<C>>) {
        match event {
            Event::Tick => self.on_tick(raft),
            Event::Msg(RaftMsg::AppendResponse {
                sender,
                log_length,
                accepted,
                ..
            }) => {
                debug!("Received AppendResponse {} {}", sender, log_length);
                raft.sent_length.insert(sender, log_length);
                if accepted {
                    self.commit_log(raft);
                }
                (NodeRaftState::Leader(self), vec![])
            }
            Event::Msg(_) => (NodeRaftState::Leader(self), vec![]),
            Event::Command(cmd) => self.on_command(raft, cmd),
        }
    }

    fn on_tick<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
    ) -> (NodeRaftState, Vec<NodeOutput<C>>) {
        let msgs = self.replicate_log(raft);
        (NodeRaftState::Leader(self), msgs)
    }

    fn replicate_log<C: Command, S: LogStorage<C>>(
        &self,
        raft: &mut Raft<C, S>,
    ) -> Vec<NodeOutput<C>> {
        raft.sent_length
            .iter()
            .map(|(peer_id, log_length)| {
                let log_prefix_len = (*log_length).min(raft.log_storage.len());
                let log_entries = raft.log_storage.entries(log_prefix_len);
                let log_prefix_term = raft.log_storage.prefix_term(log_prefix_len).unwrap_or(0);

                NodeOutput::One((
                    peer_id.clone(),
                    RaftMsg::AppendRequest(AppendRequest {
                        leader_id: raft.own_id.clone(),
                        term: self.term,
                        // todo: here need to substitude values for this peer
                        log_prefix_len,
                        log_prefix_term,
                        commit_index: 0,
                        log_entries,
                    }),
                ))
            })
            .collect()
    }

    fn commit_log<C: Command, S: LogStorage<C>>(&self, raft: &mut Raft<C, S>) {
        let mut lengths: Vec<_> = raft.sent_length.values().copied().collect();
        lengths.push(raft.log_storage.len()); // need to check leaders own log too
        lengths.sort_unstable_by(|a, b| b.cmp(a));

        // value at index n/2 is held by at least n/2 + 1 nodes
        let majority_len = lengths[lengths.len() / 2];

        // only commit entries from the current term.
        // entries from earlier terms get committed automatically
        // when (if) messages from current term get committed
        if majority_len > raft.log_storage.committed()
            && raft.log_storage.prefix_term(majority_len) == Some(self.term)
        {
            info!("Comitting! {}", majority_len);
            raft.log_storage.commit(majority_len);
        }
    }

    fn on_command<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
        cmd: C,
    ) -> (NodeRaftState, Vec<NodeOutput<C>>) {
        let entry = Entry {
            term: self.term,
            payload: Payload::Command(cmd),
        };
        raft.log_storage.append(entry);

        let msgs = self.replicate_log(raft);
        (NodeRaftState::Leader(self), msgs)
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
