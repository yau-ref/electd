use std::collections::HashSet;
use std::time::Instant;

use log::{debug, info, warn};

use super::follower::Follower;
use super::leader::Leader;
use super::log_storage::{LogStorage, LogStorageError};
use super::state::NodeRaftState;
use super::{Command, Entry, Event, NodeId, Payload, Raft, RaftMsg, StepOutput, Term};

#[derive(Debug, PartialEq)]
pub(super) struct Candidate {
    pub(super) term: Term,
    pub(super) votes: HashSet<NodeId>,
    pub(super) election_started: Instant,
}

impl Candidate {
    pub(super) fn new(term: Term, own_id: &NodeId, now: Instant) -> Self {
        Candidate {
            term,
            votes: HashSet::from([own_id.clone()]),
            election_started: now,
        }
    }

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
                info!(
                    "{} | Found newer term {}, going to become follower",
                    self, msg_term
                );
                return Follower::new(msg_term, now).act(raft, event, now);
            }
            if msg_term == self.term && matches!(msg, RaftMsg::AppendRequest(_)) {
                // another node won the election in this term
                info!("{} | Another node is the leader of term {}", self, msg_term);
                let follower = Follower {
                    voted_for: Some(raft.own_id.clone()),
                    ..Follower::new(self.term, now)
                };
                return follower.act(raft, event, now);
            }
        }

        if now - self.election_started > raft.timeouts.election {
            return Ok(self.on_election_timeout(&raft.own_id, now));
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                sender,
                term: vote_term,
                granted,
            }) if vote_term == self.term && granted => self.on_vote_granted(raft, sender),
            _ => Ok((NodeRaftState::Candidate(self), StepOutput::default())),
        }
    }

    fn on_election_timeout<C>(
        self,
        own_id: &NodeId,
        now: Instant,
    ) -> (NodeRaftState, StepOutput<C>) {
        info!("{} | Restarting elections as timeout reached!", self);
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
        mut self,
        raft: &mut Raft<C, S>,
        voter: NodeId,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        if !raft.peers.contains(&voter) {
            warn!("Ignoring vote from unknown node {}", voter);
            return Ok((NodeRaftState::Candidate(self), StepOutput::default()));
        }
        if !self.votes.insert(voter.clone()) {
            debug!("Got duplicated vote from {}", voter);
            return Ok((NodeRaftState::Candidate(self), StepOutput::default()));
        }

        let total_votes = self.votes.len();
        if total_votes > raft.peers.len().div_ceil(2) {
            info!("{} | Yaaay, I'm a leader now", self);
            self.on_elected(raft)
        } else {
            info!(
                "{} | Got {} votes, which is not enough, waiting for more",
                self, total_votes
            );
            Ok((NodeRaftState::Candidate(self), StepOutput::default()))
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
            NodeRaftState::Leader(Leader::new(self.term, &raft.peers, raft.log_storage.len())),
            StepOutput::default(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::Candidate;
    use crate::kv::KvCommand;
    use crate::raft::follower::Follower;
    use crate::raft::leader::Leader;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::state::NodeRaftState;
    use crate::raft::test_utils::{noop_entry, test_raft};
    use crate::raft::{AppendRequest, Event, NodeOutput, RaftMsg, Term};

    fn expect_candidate(state: NodeRaftState) -> Candidate {
        match state {
            NodeRaftState::Candidate(candidate) => candidate,
            other => panic!("expected a candidate, got {}", other),
        }
    }

    fn granted_vote(voter: &str, term: Term) -> Event<KvCommand> {
        Event::Msg(RaftMsg::VoteResponse {
            sender: voter.into(),
            term,
            granted: true,
        })
    }

    #[test]
    fn on_elected_appends_noop() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);

        let candidate = Candidate::new(term, &raft.own_id, Instant::now());
        let (new_state, out) = candidate.on_elected(&mut raft)?;

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()))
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
        let candidate = Candidate::new(term, &raft.own_id, now);
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node1", term), now)?;

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()))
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
        let (new_state, _) = Candidate::new(term, &raft.own_id, now).act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                sender: "node1".into(),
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
        // 6 nodes: a majority is 4 votes
        let (mut raft, _, _) = test_raft(5);
        let now = Instant::now();

        let candidate = Candidate::new(term, &raft.own_id, now);
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node1", term), now)?;
        let candidate = expect_candidate(new_state);
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node2", term), now)?;

        // its own vote, node1 and node2: 3 votes are not enough
        let candidate = expect_candidate(new_state);
        assert_eq!(candidate.votes.len(), 3);

        let (new_state, _) = candidate.act(&mut raft, granted_vote("node3", term), now)?;
        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()))
        );
        Ok(())
    }

    #[test]
    fn candidate_steps_down_on_append_request_from_same_term() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        // node1 won the election in this term and sends its no-op
        let (new_state, out) = Candidate::new(term, &raft.own_id, now).act(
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

        let (new_state, out) = Candidate::new(term, &raft.own_id, now).act(
            &mut raft,
            Event::Msg(RaftMsg::VoteResponse {
                sender: "node1".into(),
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

    #[test]
    fn candidate_counts_repeated_vote_once() -> Result<(), LogStorageError> {
        let term = 1;
        // 5 nodes: a majority is 3 votes
        let (mut raft, _, _) = test_raft(4);
        let now = Instant::now();

        let candidate = Candidate::new(term, &raft.own_id, now);
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node1", term), now)?;

        // the same vote again, as when UDP delivers a packet twice
        let candidate = expect_candidate(new_state);
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node1", term), now)?;
        let candidate = expect_candidate(new_state);
        assert_eq!(candidate.votes.len(), 2);

        // a vote from another node makes 3
        let (new_state, _) = candidate.act(&mut raft, granted_vote("node2", term), now)?;
        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()))
        );
        Ok(())
    }

    #[test]
    fn candidate_ignores_votes_from_unknown_nodes() -> Result<(), LogStorageError> {
        let term = 1;
        // 3 nodes: one more vote would be a majority
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let mut candidate = Candidate::new(term, &raft.own_id, now);
        // a node that is not in the config, and a packet that claims to be from this node
        for voter in ["node9", "node0"] {
            let (new_state, out) = candidate.act(&mut raft, granted_vote(voter, term), now)?;
            assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);
            candidate = expect_candidate(new_state);
        }

        // only its own vote is counted
        assert_eq!(candidate.votes.len(), 1);
        assert!(raft.log_storage.is_empty());
        Ok(())
    }
}
