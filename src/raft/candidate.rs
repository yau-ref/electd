use super::*;

impl Candidate {
    pub(super) fn act<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
        event: Event<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        // checked before the election timeout, so a message from a new leader is not lost
        if let Event::Msg(msg) = &event {
            let msg_term = msg.term();
            if msg_term > self.term {
                // a newer term exists: step down and handle the message as a follower
                info!("Found newer term {}, going to become follower", msg_term);
                return Follower::new(msg_term, now).act(raft, event, now);
            }
            if msg_term == self.term && matches!(msg, RaftMsg::AppendRequest(_)) {
                // another node won the election in this term
                info!("Another node is the leader of term {}", msg_term);
                let follower = Follower {
                    voted_for: Some(raft.own_id.clone()),
                    ..Follower::new(self.term, now)
                };
                return follower.act(raft, event, now);
            }
        }

        // todo: reconsider type casting
        if now - self.election_started > Duration::from_millis(raft.election_timeout as u64) {
            return Ok(self.on_election_timeout(&raft.own_id, now));
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                term: vote_term,
                granted,
            }) if vote_term == self.term && granted => self.on_vote_granted(raft),
            _ => Ok((NodeRaftState::Candidate(self), StepOutput::default())),
        }
    }

    fn on_election_timeout<C>(
        self,
        own_id: &NodeId,
        now: Instant,
    ) -> (NodeRaftState, StepOutput<C>) {
        info!("Restarting elections as timeout reached!");
        (
            NodeRaftState::Follower(Follower {
                term: self.term,
                last_heartbeat: now,
                leader_id: None,
                // recording self-vote
                voted_for: Some(own_id.clone()),
            }),
            StepOutput::default(),
        )
    }

    fn on_vote_granted<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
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
            Ok((
                NodeRaftState::Candidate(Candidate {
                    votes_received: total_votes,
                    ..self
                }),
                StepOutput::default(),
            ))
        }
    }

    fn on_elected<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        raft.log_storage.append(Entry {
            term: self.term,
            payload: Payload::Noop,
        })?;
        Ok((
            NodeRaftState::Leader(Leader::new(self.term, &raft.peers)),
            StepOutput::default(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::raft::NodeOutput;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::test_utils::{noop_entry, test_raft};
    use crate::stm::{Candidate, Follower, Leader, NodeRaftState};
    use crate::types::{AppendRequest, Event, RaftMsg};

    #[test]
    fn on_elected_appends_noop() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);

        let (new_state, out) = Candidate {
            term,
            votes_received: 2,
            election_started: Instant::now(),
        }
        .on_elected(&mut raft)?;

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
        assert_eq!(raft.log_storage.entries(0)?, vec![noop_entry(term)]);
        // the no-op is sent on the next tick, not right away
        assert!(out.msgs.is_empty());
        assert!(out.committed.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn granted_vote_makes_candidate_leader() -> Result<(), LogStorageError> {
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
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
        // the new leader appended a no-op entry
        assert_eq!(raft.log_storage.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn denied_vote_keeps_candidate_as_candidate() -> Result<(), LogStorageError> {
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
        )?;

        assert!(matches!(new_state, NodeRaftState::Candidate(_)));
        Ok(())
    }

    #[tokio::test]
    async fn candidate_becomes_leader_only_after_majority_of_affirmative_votes()
    -> Result<(), LogStorageError> {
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
        )?;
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
        )?;
        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers))
        );
        Ok(())
    }

    #[test]
    fn candidate_steps_down_on_append_request_from_same_term() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        // node1 won the election in this term and sends its no-op
        let (new_state, out) = Candidate {
            term,
            votes_received: 1,
            election_started: now,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![noop_entry(term)],
            })),
            now,
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Follower(Follower {
                term,
                last_heartbeat: now,
                leader_id: Some("node1".into()),
                // the candidate voted for itself in this term
                voted_for: Some("node0".into()),
            })
        );
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                    term: 1,
                    accepted: true,
                    log_length: 1,
                    ..
                }))] if &**recipient == "node1"
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        assert_eq!(raft.log_storage.entries(0)?, vec![noop_entry(term)]);
        Ok(())
    }

    #[test]
    fn candidate_steps_down_on_vote_response_with_newer_term() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Candidate {
            term,
            votes_received: 1,
            election_started: now,
        }
        .act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                term: term + 1,
                granted: false,
            }),
            now,
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Follower(Follower::new(term + 1, now))
        );
        assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);
        Ok(())
    }
}
