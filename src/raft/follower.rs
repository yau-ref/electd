use std::time::Instant;

use log::info;

use super::candidate::Candidate;
use super::log_storage::{LogStorage, LogStorageError};
use super::state::NodeRaftState;
use super::{
    AppendRequest, Command, Entry, Event, NodeId, NodeOutput, Raft, RaftMsg, StepOutput, Term,
};

#[derive(Debug, PartialEq)]
pub(super) struct Follower {
    pub(super) term: Term,
    pub(super) last_heartbeat: Instant,
    pub(super) leader_id: Option<NodeId>,
    pub(super) voted_for: Option<NodeId>,
}

impl Follower {
    pub(super) fn new(term: Term, now: Instant) -> Self {
        Follower {
            term,
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
    }

    pub(super) fn act<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
        event: Event<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        match event {
            Event::Tick => self.on_tick(raft, now),
            Event::Msg(RaftMsg::VoteRequest {
                term: suggested_term,
                candidate_id,
                log_length,
                log_term,
            }) => self.on_vote_request(
                raft,
                suggested_term,
                candidate_id,
                now,
                log_length,
                log_term,
            ),
            Event::Msg(RaftMsg::AppendRequest(req)) => self.on_append_request(raft, req, now),
            Event::Msg(_) => Ok((NodeRaftState::Follower(self), StepOutput::default())),
            Event::Command(cmd) => {
                info!("{} | Received cmd {:?}", self, cmd);
                Ok((NodeRaftState::Follower(self), StepOutput::default()))
            }
        }
    }

    fn on_tick<C: Command, S: LogStorage<C>>(
        self,
        raft: &Raft<C, S>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        if now - self.last_heartbeat > raft.timeouts.election {
            let new_term = self.term + 1;
            info!(
                "{} | No leader for too long, starting election, term = {}",
                self, new_term
            );
            let log_length = raft.log_storage.len();
            let log_term = raft.log_storage.prefix_term(log_length)?.unwrap_or(0);
            Ok((
                NodeRaftState::Candidate(Candidate::new(new_term, &raft.own_id, now)),
                StepOutput::msgs(vec![NodeOutput::All(RaftMsg::VoteRequest {
                    term: new_term,
                    candidate_id: raft.own_id.clone(),
                    log_length,
                    log_term,
                })]),
            ))
        } else {
            Ok((NodeRaftState::Follower(self), StepOutput::default()))
        }
    }

    fn on_vote_request<C: Command, S: LogStorage<C>>(
        self,
        raft: &Raft<C, S>,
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

        let local_log_length = raft.log_storage.len();
        let local_log_term = raft.log_storage.prefix_term(local_log_length)?.unwrap_or(0);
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
                sender: raft.own_id.clone(),
                term,
                granted: agreed,
            },
        ));

        let last_heartbeat = if agreed { now } else { self.last_heartbeat };
        Ok((
            NodeRaftState::Follower(Follower {
                term,
                last_heartbeat,
                voted_for,
                leader_id,
            }),
            StepOutput::msgs(vec![response]),
        ))
    }

    fn on_append_request<C: Command, S: LogStorage<C>>(
        self,
        raft: &mut Raft<C, S>,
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

        let local_log_prefix_term = raft.log_storage.prefix_term(log_prefix_len)?.unwrap_or(0);

        let log_ok = (raft.log_storage.len() >= log_prefix_len)
            && (log_prefix_len == 0 || local_log_prefix_term == log_prefix_term);

        let accepted = sender_term == state.term && log_ok;

        // if accepted this part of followers log matches leaders log
        let matched_len = log_prefix_len + log_entries.len() as u64;

        let committed = if accepted {
            state.append_entries(raft, log_prefix_len, log_entries)?;
            // only commit what we know matches the leaders log
            let commit_to = commit_len.min(matched_len);
            let committed = raft.commit(commit_to)?;
            if !committed.is_empty() {
                info!(
                    "{} | Committed {} entries, committed length = {}",
                    state,
                    committed.len(),
                    raft.commit_len
                );
            }
            committed
                .into_iter()
                .filter_map(|entry| entry.payload.into_command())
                .collect()
        } else {
            info!("{} | Rejecting append!", state);
            vec![]
        };

        let log_length = if accepted {
            matched_len
        } else {
            raft.log_storage.len()
        };
        let response = NodeOutput::One((
            sender,
            RaftMsg::AppendResponse {
                // our own term, so an old leader can see that it's old
                term: state.term,
                accepted,
                sender: raft.own_id.clone(),
                log_length,
            },
        ));

        let last_heartbeat = if accepted { now } else { state.last_heartbeat };
        Ok((
            NodeRaftState::Follower(Follower {
                last_heartbeat,
                ..state
            }),
            StepOutput {
                msgs: vec![response],
                committed,
            },
        ))
    }

    fn append_entries<C: Command, S: LogStorage<C>>(
        &self,
        raft: &mut Raft<C, S>,
        log_prefix_len: u64,
        log_entries: Vec<Entry<C>>,
    ) -> Result<(), LogStorageError> {
        if log_entries.is_empty() {
            return Ok(());
        }
        let log_len = raft.log_storage.len();
        let suffix_len = log_entries.len() as u64;
        if log_len > log_prefix_len {
            let last_common = log_len.min(log_prefix_len + suffix_len) - 1;
            let sent_term = log_entries[(last_common - log_prefix_len) as usize].term;
            if raft.log_storage.term(last_common)? != Some(sent_term) {
                info!(
                    "{} | truncating log of len {} to {}",
                    self, log_len, log_prefix_len
                );
                raft.log_storage.truncate(log_prefix_len)?;
            }
        }
        // skip the sent entries the follower already has
        let already_have = raft.log_storage.len() - log_prefix_len;
        for entry in log_entries.into_iter().skip(already_have as usize) {
            raft.log_storage.append(entry)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::Follower;
    use crate::kv::KvCommand;
    use crate::raft::candidate::Candidate;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::state::NodeRaftState;
    use crate::raft::test_utils::{noop_entry, set_entry, test_raft};
    use crate::raft::{AppendRequest, Event, NodeOutput, RaftMsg};

    #[test]
    fn follower_becomes_candidate_after_heartbeat_timeout() -> Result<(), LogStorageError> {
        let term = 0;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Follower {
            term,
            last_heartbeat: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(&mut raft, Event::Tick, now)?;

        assert!(matches!(new_state, NodeRaftState::Follower(_)));
        assert!(out.msgs.is_empty());

        let last_heartbeat = now - (raft.timeouts.election + Duration::from_millis(1));

        let (new_state, out) = Follower {
            term,
            last_heartbeat,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(&mut raft, Event::Tick, now)?;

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
    fn follower_grants_vote_request_for_newer_term() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (_, out) = Follower {
            term: 0,
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: Some("node1".into()),
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            &mut raft,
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
            &mut raft,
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
            last_heartbeat: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            &mut raft,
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
    fn follower_outputs_committed_commands() -> Result<(), LogStorageError> {
        let (mut raft, _, _) = test_raft(1);
        let now = Instant::now();

        // entries arrive, but the leader has not committed them yet
        let (new_state, out) = Follower {
            term: 1,
            last_heartbeat: now,
            leader_id: Some("node1".into()),
            voted_for: None,
        }
        .act(
            &mut raft,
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
        let (new_state, out) = follower.act(&mut raft, heartbeat(), now)?;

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
        // the noop is committed too, but it is not in the output
        assert_eq!(out.committed, expected);
        assert_eq!(raft.commit_len, 3);

        // same heartbeat again: nothing new is committed
        let NodeRaftState::Follower(follower) = new_state else {
            panic!("node should stay a follower");
        };
        let (_, out) = follower.act(&mut raft, heartbeat(), now)?;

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
        assert!(out.committed.is_empty(), "unexpected output: {:?}", out);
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
            last_heartbeat: now,
            leader_id: None,
            voted_for: Some("node2".into()),
        }
        .act(
            &mut raft,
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
            last_heartbeat: now,
            leader_id: Some("node2".into()),
            voted_for: None,
        }
        .act(
            &mut raft,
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

        // the node restarts. What if commit_len started at the log length?
        // Remove this line, and the test passes
        raft.commit_len = raft.log_storage.len();

        // meanwhile node1 became the leader of term 2 and committed `x=2` with node2
        let now = Instant::now();
        let (_, out) = Follower::new(1, now).act(
            &mut raft,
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
        assert_eq!(
            out.committed,
            vec![KvCommand::Set {
                key: "x".to_string(),
                value: "2".to_string(),
            }]
        );
        Ok(())
    }
}
