use std::collections::HashSet;
use std::time::Instant;

use log::{debug, info, warn};

use super::NodeRaftState;
use super::follower::Follower;
use super::leader::Leader;
use crate::raft::context::Context;
use crate::raft::log_storage::LogStorageError;
use crate::raft::{Command, Entry, Event, NodeId, NodeOutput, Payload, RaftMsg, StepOutput, Term};

#[derive(Debug, PartialEq)]
pub struct Candidate {
    pub(super) term: Term,
    pub(super) votes: HashSet<NodeId>,
    pub(super) election_deadline: Instant,
}

impl Candidate {
    pub(super) fn new(term: Term, own_id: &NodeId, election_deadline: Instant) -> Self {
        Candidate {
            term,
            votes: HashSet::from([own_id.clone()]),
            election_deadline,
        }
    }

    // todo: move state transitions to state/mod.rs, so the states don't depend on each other
    pub(super) fn start_election<C: Command>(
        ctx: &Context<'_, C>,
        term: Term,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let log_length = ctx.log.len();
        let log_term = ctx.log.prefix_term(log_length)?.unwrap_or(0);
        let candidate = Candidate::new(term, ctx.own_id, ctx.election_deadline(now));
        Ok((
            NodeRaftState::Candidate(candidate),
            StepOutput::msgs(vec![NodeOutput::All(RaftMsg::VoteRequest {
                term,
                candidate_id: ctx.own_id.clone(),
                log_length,
                log_term,
            })]),
        ))
    }

    pub fn act<C: Command>(
        self,
        mut ctx: Context<'_, C>,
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
                let follower = Follower::new(msg_term, ctx.election_deadline(now));
                return follower.act(ctx, event, now);
            }
            if msg_term == self.term && matches!(msg, RaftMsg::AppendRequest(_)) {
                // another node won the election in this term
                info!("{} | Another node is the leader of term {}", self, msg_term);
                let follower = Follower {
                    voted_for: Some(ctx.own_id.clone()),
                    ..Follower::new(self.term, ctx.election_deadline(now))
                };
                return follower.act(ctx, event, now);
            }
        }

        if now > self.election_deadline {
            let new_term = self.term + 1;
            info!("{} | Election timed out, starting term {}", self, new_term);
            return Self::start_election(&ctx, new_term, now);
        }

        match event {
            Event::Msg(RaftMsg::VoteResponse {
                sender,
                term: vote_term,
                granted,
            }) if vote_term == self.term && granted => self.on_vote_granted(&mut ctx, sender),
            _ => Ok((NodeRaftState::Candidate(self), StepOutput::default())),
        }
    }

    fn on_vote_granted<C: Command>(
        mut self,
        ctx: &mut Context<'_, C>,
        voter: NodeId,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        if !ctx.peers.contains(&voter) {
            warn!("Ignoring vote from unknown node {}", voter);
            return Ok((NodeRaftState::Candidate(self), StepOutput::default()));
        }
        if !self.votes.insert(voter.clone()) {
            debug!("Got duplicated vote from {}", voter);
            return Ok((NodeRaftState::Candidate(self), StepOutput::default()));
        }

        let total_votes = self.votes.len();
        if total_votes > ctx.peers.len().div_ceil(2) {
            info!("{} | Yaaay, I'm a leader now", self);
            self.on_elected(ctx)
        } else {
            info!(
                "{} | Got {} votes, which is not enough, waiting for more",
                self, total_votes
            );
            Ok((NodeRaftState::Candidate(self), StepOutput::default()))
        }
    }

    fn on_elected<C: Command>(
        self,
        ctx: &mut Context<'_, C>,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        ctx.log.append(Entry {
            term: self.term,
            payload: Payload::Noop,
        })?;
        Ok((
            NodeRaftState::Leader(Leader::new(self.term, ctx.peers, ctx.log.len())),
            StepOutput::default(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::Candidate;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::state::NodeRaftState;
    use crate::raft::state::follower::Follower;
    use crate::raft::state::leader::Leader;
    use crate::raft::test_utils::{TEST_ELECTION_TIMEOUT, noop_entry, test_raft};
    use crate::raft::{AppendRequest, Event, NodeOutput, RaftMsg, Term};
    use crate::stm::KvCommand;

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
        let (new_state, out) = candidate.on_elected(&mut raft.ctx())?;

        assert_eq!(
            new_state,
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()))
        );
        assert_eq!(raft.log_storage.entries(0)?, vec![noop_entry(term)]);
        // the no-op is sent on the next tick, not right away
        assert!(out.msgs.is_empty());
        assert_eq!(out.commit_len, None);
        Ok(())
    }

    #[tokio::test]
    async fn granted_vote_makes_candidate_leader() -> Result<(), LogStorageError> {
        let term = 0;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();
        let candidate = Candidate::new(term, &raft.own_id, now);
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node1", term), now)?;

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
            raft.ctx(),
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
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node1", term), now)?;
        let candidate = expect_candidate(new_state);
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node2", term), now)?;

        // its own vote, node1 and node2: 3 votes are not enough
        let candidate = expect_candidate(new_state);
        assert_eq!(candidate.votes.len(), 3);

        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node3", term), now)?;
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
            raft.ctx(),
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
                election_deadline: now + TEST_ELECTION_TIMEOUT,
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
            raft.ctx(),
            Event::Msg(RaftMsg::VoteResponse {
                sender: "node1".into(),
                term: term + 1,
                granted: false,
            }),
            now,
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Follower(Follower::new(term + 1, now + TEST_ELECTION_TIMEOUT))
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
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node1", term), now)?;

        // the same vote again, as when UDP delivers a packet twice
        let candidate = expect_candidate(new_state);
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node1", term), now)?;
        let candidate = expect_candidate(new_state);
        assert_eq!(candidate.votes.len(), 2);

        // a vote from another node makes 3
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node2", term), now)?;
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
            let (new_state, out) = candidate.act(raft.ctx(), granted_vote(voter, term), now)?;
            assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);
            candidate = expect_candidate(new_state);
        }

        // only its own vote is counted
        assert_eq!(candidate.votes.len(), 1);
        assert!(raft.log_storage.is_empty());
        Ok(())
    }

    #[test]
    fn candidate_starts_next_election_right_after_timeout() -> Result<(), LogStorageError> {
        let term = 2;
        // 5 nodes: a majority is 3 votes
        let (mut raft, _, _) = test_raft(4);
        raft.log_storage.append(noop_entry(1))?;
        let now = Instant::now();

        let candidate = Candidate::new(term, &raft.own_id, now + TEST_ELECTION_TIMEOUT);
        let (new_state, _) = candidate.act(raft.ctx(), granted_vote("node1", term), now)?;
        let candidate = expect_candidate(new_state);

        let later = now + TEST_ELECTION_TIMEOUT + Duration::from_millis(1);
        let (new_state, out) = candidate.act(raft.ctx(), Event::Tick, later)?;

        let candidate = expect_candidate(new_state);
        assert_eq!(candidate.term, term + 1);
        // the vote of node1 was for the old term
        assert_eq!(candidate.votes.len(), 1);
        assert_eq!(candidate.election_deadline, later + TEST_ELECTION_TIMEOUT);
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::All(RaftMsg::VoteRequest {
                    term: 3,
                    candidate_id,
                    log_length: 1,
                    log_term: 1,
                })] if &**candidate_id == "node0"
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }
}
