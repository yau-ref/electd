use std::time::Instant;

use log::info;

use super::NodeRaftState;
use super::candidate::Candidate;
use crate::raft::context::Context;
use crate::raft::log_storage::LogStorageError;
use crate::raft::{
    AppendRequest, Command, Entry, Event, NodeId, NodeOutput, RaftMsg, StepOutput, Term,
};

#[derive(Debug, PartialEq)]
pub struct Follower {
    pub(super) term: Term,
    pub(super) election_deadline: Instant,
    pub(super) leader_id: Option<NodeId>,
    pub(super) voted_for: Option<NodeId>,
}

impl Follower {
    pub(super) fn new(term: Term, election_deadline: Instant) -> Self {
        Follower {
            term,
            election_deadline,
            leader_id: None,
            voted_for: None,
        }
    }

    pub fn act<C: Command>(
        self,
        mut ctx: Context<'_, C>,
        event: Event<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        match event {
            Event::Tick => self.on_tick(&ctx, now),
            Event::Msg(RaftMsg::VoteRequest {
                term: suggested_term,
                candidate_id,
                log_length,
                log_term,
            }) => self.on_vote_request(
                &ctx,
                suggested_term,
                candidate_id,
                now,
                log_length,
                log_term,
            ),
            Event::Msg(RaftMsg::AppendRequest(req)) => self.on_append_request(&mut ctx, req, now),
            Event::Msg(_) => Ok((NodeRaftState::Follower(self), StepOutput::default())),
            Event::Command(cmd) => {
                info!("{} | Received cmd {:?}", self, cmd);
                Ok((NodeRaftState::Follower(self), StepOutput::default()))
            }
        }
    }

    fn on_tick<C: Command>(
        self,
        ctx: &Context<'_, C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        if now > self.election_deadline {
            let new_term = self.term + 1;
            info!(
                "{} | No leader for too long, starting election, term = {}",
                self, new_term
            );
            let log_length = ctx.log.len();
            let log_term = ctx.log.prefix_term(log_length)?.unwrap_or(0);
            let candidate = Candidate::new(new_term, ctx.own_id, ctx.election_deadline(now));
            Ok((
                NodeRaftState::Candidate(candidate),
                StepOutput::msgs(vec![NodeOutput::All(RaftMsg::VoteRequest {
                    term: new_term,
                    candidate_id: ctx.own_id.clone(),
                    log_length,
                    log_term,
                })]),
            ))
        } else {
            Ok((NodeRaftState::Follower(self), StepOutput::default()))
        }
    }

    fn on_vote_request<C: Command>(
        self,
        ctx: &Context<'_, C>,
        suggested_term: Term,
        candidate_id: NodeId,
        now: Instant,
        log_length: u64,
        log_term: Term,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let (voted_for, leader_id) = if suggested_term > self.term {
            (None, None)
        } else {
            (self.voted_for, self.leader_id)
        };
        let term = suggested_term.max(self.term);

        let local_log_length = ctx.log.len();
        let local_log_term = ctx.log.prefix_term(local_log_length)?.unwrap_or(0);
        let log_ok = log_term > local_log_term
            || (log_term == local_log_term && log_length >= local_log_length);

        let agreed = suggested_term == term
            && log_ok
            && voted_for.as_ref().is_none_or(|vote| *vote == candidate_id);

        let voted_for = if agreed {
            Some(candidate_id.clone())
        } else {
            voted_for
        };

        let response = NodeOutput::One((
            candidate_id,
            RaftMsg::VoteResponse {
                sender: ctx.own_id.clone(),
                term,
                granted: agreed,
            },
        ));

        let election_deadline = if agreed {
            ctx.election_deadline(now)
        } else {
            self.election_deadline
        };
        Ok((
            NodeRaftState::Follower(Follower {
                term,
                election_deadline,
                voted_for,
                leader_id,
            }),
            StepOutput::msgs(vec![response]),
        ))
    }

    fn on_append_request<C: Command>(
        self,
        ctx: &mut Context<'_, C>,
        req: AppendRequest<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let AppendRequest {
            leader_id: sender,
            term: sender_term,
            log_entries,
            log_prefix_len,
            log_prefix_term,
            commit_len,
        } = req;

        let mut state = self;
        if sender_term > state.term {
            info!(
                "{} | Got new leader = {:?}, term = {}",
                state, sender, sender_term
            );
            state.term = sender_term;
            state.voted_for = None;
        }
        // there is only one leader per term, so the sender is our leader
        if sender_term == state.term {
            state.leader_id = Some(sender.clone());
        }

        let local_log_prefix_term = ctx.log.prefix_term(log_prefix_len)?.unwrap_or(0);

        let log_ok = (ctx.log.len() >= log_prefix_len)
            && (log_prefix_len == 0 || local_log_prefix_term == log_prefix_term);

        let accepted = sender_term == state.term && log_ok;

        // if accepted this part of followers log matches leaders log
        let matched_len = log_prefix_len + log_entries.len() as u64;

        let new_commit_len = if accepted {
            state.append_entries(ctx, log_prefix_len, log_entries)?;
            // only commit what we know matches the leaders log
            let commit_to = commit_len.min(matched_len);
            if commit_to > ctx.commit_len {
                info!("{} | Committing up to {}", state, commit_to);
                Some(commit_to)
            } else {
                None
            }
        } else {
            info!("{} | Rejecting append!", state);
            None
        };

        let log_length = if accepted { matched_len } else { ctx.log.len() };
        let response = NodeOutput::One((
            sender,
            RaftMsg::AppendResponse {
                // our own term, so an old leader can see that it's old
                term: state.term,
                accepted,
                sender: ctx.own_id.clone(),
                log_length,
            },
        ));

        let election_deadline = if accepted {
            ctx.election_deadline(now)
        } else {
            state.election_deadline
        };
        Ok((
            NodeRaftState::Follower(Follower {
                election_deadline,
                ..state
            }),
            StepOutput {
                msgs: vec![response],
                commit_len: new_commit_len,
            },
        ))
    }

    fn append_entries<C: Command>(
        &self,
        ctx: &mut Context<'_, C>,
        log_prefix_len: u64,
        log_entries: Vec<Entry<C>>,
    ) -> Result<(), LogStorageError> {
        if log_entries.is_empty() {
            return Ok(());
        }
        let log_len = ctx.log.len();
        let suffix_len = log_entries.len() as u64;
        if log_len > log_prefix_len {
            let last_common = log_len.min(log_prefix_len + suffix_len) - 1;
            let sent_term = log_entries[(last_common - log_prefix_len) as usize].term;
            if ctx.log.term(last_common)? != Some(sent_term) {
                info!(
                    "{} | truncating log of len {} to {}",
                    self, log_len, log_prefix_len
                );
                ctx.log.truncate(log_prefix_len)?;
            }
        }
        // skip the sent entries the follower already has
        let already_have = ctx.log.len() - log_prefix_len;
        for entry in log_entries.into_iter().skip(already_have as usize) {
            ctx.log.append(entry)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::Follower;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::state::NodeRaftState;
    use crate::raft::state::candidate::Candidate;
    use crate::raft::test_utils::{noop_entry, set_entry, test_raft};
    use crate::raft::{AppendRequest, Committed, Event, NodeOutput, RaftMsg};
    use crate::stm::KvCommand;

    #[test]
    fn follower_becomes_candidate_after_heartbeat_timeout() -> Result<(), LogStorageError> {
        let term = 0;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Follower {
            term,
            election_deadline: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(raft.ctx(), Event::Tick, now)?;

        assert!(matches!(new_state, NodeRaftState::Follower(_)));
        assert!(out.msgs.is_empty());

        let (new_state, out) = Follower {
            term,
            election_deadline: now - Duration::from_millis(1),
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(raft.ctx(), Event::Tick, now)?;

        assert!(matches!(
            new_state,
            NodeRaftState::Candidate(Candidate { term: 1, .. })
        ));
        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::All(RaftMsg::VoteRequest {
                term: 1,
                candidate_id,
                log_length: 0,
                log_term: 0,
            })] if &**candidate_id == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_picks_new_election_timeout_on_each_heartbeat() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        let now = Instant::now();
        let heartbeat = || {
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![],
            }))
        };

        let mut follower = Follower::new(1, now);
        for timeout_ms in [150, 300, 220] {
            let timeout = Duration::from_millis(timeout_ms);
            let (new_state, _) = follower.act(raft.context(timeout), heartbeat(), now)?;
            let NodeRaftState::Follower(next) = new_state else {
                panic!("node should stay a follower");
            };
            assert_eq!(next.election_deadline, now + timeout);
            follower = next;
        }
        Ok(())
    }

    #[test]
    fn follower_grants_vote_request_for_newer_term() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = Follower {
            term: 0,
            election_deadline: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 1,
                candidate_id: "node1".into(),
                log_length: 0,
                log_term: 0,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 1,
                granted: true,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_refuses_vote_request_for_older_term() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 0,
                candidate_id: "node1".into(),
                log_length: 0,
                log_term: 0,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 1,
                granted: false,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_declines_vote_request_after_voting_for_another_node() -> Result<(), LogStorageError>
    {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: None,
            voted_for: Some("node1".into()),
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 1,
                candidate_id: "node2".into(),
                log_length: 0,
                log_term: 0,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 1,
                granted: false,
            }))] if &**recipient == "node2" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_refuses_vote_when_candidate_last_term_is_older() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(set_entry(2, "a", "1"))?;
        let now = Instant::now();

        let (_, out) = Follower {
            term: 2,
            election_deadline: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 3,
                candidate_id: "node1".into(),
                // longer log, but its last entry is from an older term
                log_length: 5,
                log_term: 1,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 3,
                granted: false,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_refuses_vote_when_candidate_log_is_shorter() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(set_entry(1, "b", "2"))?;
        let now = Instant::now();

        let (_, out) = Follower {
            term: 2,
            election_deadline: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 3,
                candidate_id: "node1".into(),
                // same last term, but one entry shorter
                log_length: 1,
                log_term: 1,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 3,
                granted: false,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_grants_vote_when_candidate_last_term_is_newer() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(set_entry(1, "b", "2"))?;
        let now = Instant::now();

        let (_, out) = Follower {
            term: 2,
            election_deadline: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                term: 3,
                candidate_id: "node1".into(),
                // shorter log, but its last entry is from a newer term
                log_length: 1,
                log_term: 2,
            }),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                sender,
                term: 3,
                granted: true,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        Ok(())
    }

    #[test]
    fn follower_responds_with_log_length_after_appending_entries() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        let now = Instant::now();

        let (new_state, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![set_entry(1, "a", "1"), set_entry(1, "b", "2")],
            })),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                term: 1,
                accepted: true,
                sender,
                log_length: 2,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));

        // the leader sends the next entry;
        // log_prefix_len is the number of entries the follower already has
        // so the log should grow to 3
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        let (_, out) = follower.act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 2,
                log_prefix_term: 1,
                commit_len: 0,
                log_entries: vec![set_entry(1, "c", "3")],
            })),
            now,
        )?;

        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                    term: 1,
                    accepted: true,
                    sender,
                    log_length: 3,
                }))] if &**recipient == "node1" && &**sender == "node0"
            ),
            "unexpected output: {:?}",
            out
        );
        Ok(())
    }

    #[test]
    fn follower_acks_only_entries_checked_against_leader_log() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        raft.log_storage.append(noop_entry(1))?;
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(set_entry(1, "b", "2"))?;
        let now = Instant::now();

        // a heartbeat that only checks the first entry
        let (_, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 1,
                log_prefix_term: 1,
                commit_len: 0,
                log_entries: vec![],
            })),
            now,
        )?;

        // the follower keeps its 3 entries, but acks only the 1 the leader checked
        assert_eq!(raft.log_storage.len(), 3);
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
            "unexpected output: {:?}",
            out
        );
        Ok(())
    }

    #[test]
    fn follower_appends_noop_entry() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        let now = Instant::now();

        let (_, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![noop_entry(1)],
            })),
            now,
        )?;

        assert!(matches!(
            out.msgs.as_slice(),
            [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                term: 1,
                accepted: true,
                sender,
                log_length: 1,
            }))] if &**recipient == "node1" && &**sender == "node0"
        ));
        assert_eq!(raft.log_storage.entries(0)?, vec![noop_entry(1)]);
        Ok(())
    }

    #[test]
    fn follower_outputs_commit_len_from_leader() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        let now = Instant::now();

        // entries arrive, but the leader has not committed them yet
        let (new_state, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![
                    noop_entry(1),
                    set_entry(1, "a", "1"),
                    set_entry(1, "b", "2"),
                ],
            })),
            now,
        )?;

        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((
                    _,
                    RaftMsg::AppendResponse { accepted: true, .. }
                ))]
            ),
            "unexpected output: {:?}",
            out
        );
        assert_eq!(out.commit_len, None, "unexpected output: {:?}", out);

        // heartbeat tells the follower that all 3 entries are committed
        let heartbeat = || {
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 3,
                log_prefix_term: 1,
                commit_len: 3,
                log_entries: vec![],
            }))
        };
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        let (new_state, out) = follower.act(raft.ctx(), heartbeat(), now)?;
        assert_eq!(out.commit_len, Some(3), "unexpected output: {:?}", out);

        // Raft::run applies it after the step:
        let expected = vec![
            KvCommand::Set {
                key: "a".to_string(),
                value: "1".to_string(),
            },
            KvCommand::Set {
                key: "b".to_string(),
                value: "2".to_string(),
            },
        ];
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((
                    _,
                    RaftMsg::AppendResponse { accepted: true, .. }
                ))]
            ),
            "unexpected output: {:?}",
            out
        );
        assert_eq!(
            raft.commit(3)?,
            Some(Committed {
                commit_len: 3,
                commands: expected,
            })
        );

        // same heartbeat again: nothing new is committed
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        let (_, out) = follower.act(raft.ctx(), heartbeat(), now)?;

        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((
                    _,
                    RaftMsg::AppendResponse { accepted: true, .. }
                ))]
            ),
            "unexpected output: {:?}",
            out
        );
        assert_eq!(out.commit_len, None, "unexpected output: {:?}", out);
        Ok(())
    }

    #[test]
    fn follower_accepts_append_from_leader_of_same_term_it_did_not_know()
    -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        // the node voted for another candidate, so it does not know the leader yet
        let (new_state, out) = Follower {
            term: 1,
            election_deadline: now,
            leader_id: None,
            voted_for: Some("node2".into()),
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![noop_entry(1)],
            })),
            now,
        )?;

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
            "unexpected output: {:?}",
            out
        );
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        assert_eq!(follower.leader_id, Some("node1".into()));
        // the vote in this term is kept
        assert_eq!(follower.voted_for, Some("node2".into()));
        Ok(())
    }

    #[test]
    fn follower_rejects_append_from_old_leader_and_sends_own_term() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Follower {
            term: 2,
            election_deadline: now,
            leader_id: Some("node2".into()),
            voted_for: None,
        }
        .act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![noop_entry(1)],
            })),
            now,
        )?;

        // term 2 in the response tells node1 that it is not the leader any more
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                    term: 2,
                    accepted: false,
                    log_length: 0,
                    ..
                }))] if &**recipient == "node1"
            ),
            "unexpected output: {:?}",
            out
        );
        assert!(raft.log_storage.is_empty());
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        assert_eq!(follower.leader_id, Some("node2".into()));
        Ok(())
    }

    #[test]
    fn follower_outputs_new_entries_that_replace_uncommitted_ones_after_restart()
    -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        // this node was the leader of term 1. It appended its no-op and `x=1`,
        // then crashed before it sent them, so they were never committed
        raft.log_storage.append(noop_entry(1))?;
        raft.log_storage.append(set_entry(1, "x", "1"))?;
        // the node restarts: its state machine applied nothing, so commit_len stays 0.
        // Starting from the log length instead would skip `x=2` below

        // meanwhile node1 became the leader of term 2 and committed `x=2` with node2
        let now = Instant::now();
        let (_, out) = Follower::new(1, now).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 2,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 2,
                log_entries: vec![noop_entry(2), set_entry(2, "x", "2")],
            })),
            now,
        )?;

        // the follower replaces its uncommitted entries with the leader's ones
        assert_eq!(
            raft.log_storage.entries(0)?,
            vec![noop_entry(2), set_entry(2, "x", "2")]
        );
        // and the state machine must get `x=2`
        assert_eq!(out.commit_len, Some(2), "unexpected output: {:?}", out);
        assert_eq!(
            raft.commit(2)?,
            Some(Committed {
                commit_len: 2,
                commands: vec![KvCommand::Set {
                    key: "x".to_string(),
                    value: "2".to_string(),
                }],
            })
        );
        Ok(())
    }

    #[test]
    fn follower_does_not_commit_applied_entries_again_after_restart() -> Result<(), LogStorageError>
    {
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(1))?;
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        // the node restarts, its state machine has applied both entries,
        // so Raft::new gets commit_len = 2
        raft.commit_len = 2;
        let now = Instant::now();

        // a heartbeat from the leader that has committed the same 2 entries
        let (new_state, out) = Follower::new(1, now).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 2,
                log_prefix_term: 1,
                commit_len: 2,
                log_entries: vec![],
            })),
            now,
        )?;
        assert_eq!(out.commit_len, None, "unexpected output: {:?}", out);

        // a new entry gets committed: only it goes to the state machine
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        let (_, out) = follower.act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: 1,
                log_prefix_len: 2,
                log_prefix_term: 1,
                commit_len: 3,
                log_entries: vec![set_entry(1, "b", "2")],
            })),
            now,
        )?;
        assert_eq!(out.commit_len, Some(3), "unexpected output: {:?}", out);
        assert_eq!(
            raft.commit(3)?,
            Some(Committed {
                commit_len: 3,
                commands: vec![KvCommand::Set {
                    key: "b".to_string(),
                    value: "2".to_string(),
                }],
            })
        );
        Ok(())
    }
}
