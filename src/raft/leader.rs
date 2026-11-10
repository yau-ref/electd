use super::*;

impl Raft {
    pub async fn act_leader(&mut self, term: Term, event: Event) -> NodeRaftState {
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
                self.send_all(append_request).await;
                NodeRaftState::Leader { term }
            }
            Event::Msg(msg @ RaftMsg::AppendResponse { .. }) => {
                info!("Received AppendResponse {:?}", msg);
                self.become_leader(term)
            }
            Event::Msg(_) => self.become_leader(term),
            Event::Command(cmd) => {
                info!("Received cmd {:?}", cmd);
                self.become_leader(term)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::test_utils::test_raft;
    use crate::raft::{NodeOutput, Raft, event_stream};
    use crate::stm::NodeRaftState;
    use crate::types::{Event, RaftMsg};
    use futures::StreamExt;
    use tokio;

    const CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

    #[tokio::test]
    async fn leader_on_tick_sends_heartbeat() {
        let term = 0;
        let (mut raft, mut output) = test_raft(2);
        let new_state = raft.act_leader(0, Event::Tick).await;
        let expected_state = NodeRaftState::Leader { term: term };
        // stay in leader state
        assert_eq!(new_state, expected_state);
        // send heartbeat to others
        let out = tokio::time::timeout(CHECK_TIMEOUT, output.next())
            .await
            .expect("timed out waiting for heartbeat output")
            .unwrap();
        assert!(matches!(
            out,
            NodeOutput::All(RaftMsg::AppendRequest {
                leader_id,
                term: message_term,
                ..
            }) if leader_id == "node0" && message_term == term
        ))
    }
}
