use super::*;

impl Candidate {
    pub(super) fn act<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
        event: Event<C>,
        now: Instant,
    ) -> (NodeRaftState, StepOutput<C>) {
        // todo: reconsider tpye casting
        if now - self.election_started > Duration::from_millis(raft.election_timeout as u64) {
            return self.on_election_timeout(now);
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                term: vote_term,
                granted,
            }) if vote_term == self.term && granted => self.on_vote_granted(raft),
            _ => (NodeRaftState::Candidate(self), StepOutput::default()),
        }
    }

    fn on_election_timeout<C>(self, now: Instant) -> (NodeRaftState, StepOutput<C>) {
        info!("Restarting elections as timeout reached!");
        (
            NodeRaftState::Follower(Follower {
                term: self.term,
                last_heartbeat: now,
                leader_id: None,
                voted_for: None,
            }),
            StepOutput::default(),
        )
    }

    fn on_vote_granted<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
    ) -> (NodeRaftState, StepOutput<C>) {
        // todo: remember who sent votes to make sure
        // that no duplicated votes could affect elections
        let total_votes = self.votes_received + 1;
        if total_votes > (raft.peers.len() + 1) / 2 {
            info!("Yaaay, I'm a leader now");
            self.on_elected(raft)
        } else {
            info!(
                "Got {} votes, which is not enough, waiting for more",
                total_votes
            );
            (
                NodeRaftState::Candidate(Candidate {
                    votes_received: total_votes,
                    ..self
                }),
                StepOutput::default(),
            )
        }
    }

    fn on_elected<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
    ) -> (NodeRaftState, StepOutput<C>) {
        raft.log_storage.append(Entry {
            term: self.term,
            payload: Payload::Noop,
        });
        (
            NodeRaftState::Leader(Leader::new(self.term, &raft.peers)),
            StepOutput::default(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::raft::log_storage::LogStorage;
    use crate::raft::test_utils::{noop_entry, test_raft};
    use crate::stm::{Candidate, Leader, NodeRaftState};
    use crate::types::Event;
    use crate::types::RaftMsg;

    #[test]
    fn on_elected_appends_noop() {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);

        let (new_state, out) = Candidate {
            term,
            votes_received: 2,
            election_started: Instant::now(),
        }
        .on_elected(&mut raft);

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
        assert_eq!(raft.log_storage.entries(0), vec![noop_entry(term)]);
        // the no-op is sent on the next tick, not right away
        assert!(out.msgs.is_empty());
        assert!(out.committed.is_empty());
    }

    #[tokio::test]
    async fn granted_vote_makes_candidate_leader() {
        let term = 0;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();
        let (new_state, _) = Candidate {
            term,
            votes_received: 1,
            election_started: now,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
        // the new leader appended a no-op entry
        assert_eq!(raft.log_storage.len(), 1);
    }

    #[tokio::test]
    async fn denied_vote_keeps_candidate_as_candidate() {
        let term = 0;
        let (mut raft, _, _) = test_raft(2);

        let now = Instant::now();
        let (new_state, _) = Candidate {
            term,
            votes_received: 1,
            election_started: now,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: false,
            }),
            now,
        );

        assert!(matches!(new_state, NodeRaftState::Candidate(_)));
    }

    #[tokio::test]
    async fn candidate_becomes_leader_only_after_majority_of_affirmative_votes() {
        let term = 0;
        let (mut raft, _, _) = test_raft(5);
        let now = Instant::now();
        let election_started = now;

        let (new_state, _) = Candidate {
            term,
            votes_received: 2,
            election_started,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );
        assert!(matches!(new_state, NodeRaftState::Candidate(_)));

        let (new_state, _) = Candidate {
            term,
            votes_received: 3,
            election_started,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                term,
                granted: true,
            }),
            now,
        );
        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
    }
}
