use super::*;

impl Raft {
    pub(super) async fn act_leader(&mut self, term: Term, event: Event) -> NodeRaftState {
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
