use std::collections::HashMap;
use std::time::Instant;

use log::{debug, info, warn};

use super::NodeRaftState;
use super::follower::Follower;
use crate::raft::context::Context;
use crate::raft::log_storage::LogStorageError;
use crate::raft::{
    AppendRequest, Command, Entry, Event, LogIndex, NodeId, NodeOutput, Payload, RaftMsg,
    StepOutput, Term,
};

#[derive(Debug, PartialEq)]
pub struct Leader {
    pub(super) term: Term,
    pub(super) sent_length: HashMap<NodeId, LogIndex>,
    pub(super) acked_length: HashMap<NodeId, LogIndex>,
}

impl Leader {
    pub(super) fn new(term: Term, peers: &[NodeId], log_len: LogIndex) -> Self {
        Leader {
            term,
            // like nextIndex in the Raft paper: first assume every peer has the whole log.
            // A peer that does not have it rejects, and the leader steps back
            sent_length: peers.iter().map(|peer| (peer.clone(), log_len)).collect(),
            // nothing is confirmed yet
            acked_length: peers.iter().map(|peer| (peer.clone(), 0)).collect(),
        }
    }

    pub fn act<C: Command>(
        mut self,
        mut ctx: Context<'_, C>,
        event: Event<C>,
        now: Instant,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        if let Event::Msg(msg) = &event
            && msg.term() > self.term
        {
            let new_term = msg.term();
            info!(
                "{} | Found newer term {}, I'm not a leader anymore",
                self, new_term
            );
            let follower = Follower::new(new_term, ctx.election_deadline(now));
            return follower.act(ctx, event, now);
        }

        match event {
            Event::Tick => self.on_tick(&mut ctx),
            Event::Msg(RaftMsg::AppendResponse {
                sender,
                term,
                log_length,
                accepted,
            }) => {
                debug!("Received AppendResponse {} {}", sender, log_length);
                if term != self.term {
                    debug!(
                        "Ignoring AppendResponse from {} term={} accepted={}",
                        sender, term, accepted
                    );
                    return Ok((NodeRaftState::Leader(self), StepOutput::default()));
                }
                let Some(sent_log_length) = self.sent_length.get_mut(&sender) else {
                    warn!("Ignoring AppendResponse from unknown node {}", sender);
                    return Ok((NodeRaftState::Leader(self), StepOutput::default()));
                };
                if !accepted {
                    // append was rejected, need to rollback followers log length
                    let new_length = sent_log_length.saturating_sub(1).min(log_length);
                    *sent_log_length = new_length;
                    debug!(
                        "AppendResponse rejected by {}, resending from {}",
                        sender, new_length
                    );
                    let request = self.append_request(&ctx, new_length)?;
                    return Ok((
                        NodeRaftState::Leader(self),
                        StepOutput::msgs(vec![NodeOutput::One((sender, request))]),
                    ));
                }
                *sent_log_length = log_length;
                if let Some(acked) = self.acked_length.get_mut(&sender) {
                    // a late reply to an older request must not lower it
                    *acked = (*acked).max(log_length);
                }
                let commit_len = self.new_commit_len(&ctx)?;
                Ok((
                    NodeRaftState::Leader(self),
                    StepOutput {
                        msgs: vec![],
                        commit_len,
                        appended: None,
                    },
                ))
            }
            Event::Msg(_) => Ok((NodeRaftState::Leader(self), StepOutput::default())),
            Event::Command(cmd) => self.on_command(&mut ctx, cmd),
        }
    }

    fn on_tick<C: Command>(
        self,
        ctx: &mut Context<'_, C>,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let msgs = self.replicate_log(ctx)?;
        Ok((NodeRaftState::Leader(self), StepOutput::msgs(msgs)))
    }

    fn replicate_log<C: Command>(
        &self,
        ctx: &Context<'_, C>,
    ) -> Result<Vec<NodeOutput<C>>, LogStorageError> {
        let mut lengths = self.sent_length.values();
        if let Some(&first) = lengths.next()
            && lengths.all(|&log_length| log_length == first)
        {
            return Ok(vec![NodeOutput::All(self.append_request(ctx, first)?)]);
        }

        // todo: if follower lags too much need to send smaller portions instead of a whole log
        // todo: replication is called on every tick so if there's a lagging follower leader has to fetch
        // entries for it and sends all of them every time, this is quite resource consuming

        // collecting an iterator of Results into a Result
        // stops at the first error and returns it
        self.sent_length
            .iter()
            .map(|(peer_id, &log_length)| {
                self.append_request(ctx, log_length)
                    .map(|request| NodeOutput::One((peer_id.clone(), request)))
            })
            .collect()
    }

    fn append_request<C: Command>(
        &self,
        ctx: &Context<'_, C>,
        sent_length: LogIndex,
    ) -> Result<RaftMsg<C>, LogStorageError> {
        let log_prefix_len = sent_length.min(ctx.log.len());
        Ok(RaftMsg::AppendRequest(AppendRequest {
            leader_id: ctx.own_id.clone(),
            term: self.term,
            log_prefix_len,
            log_prefix_term: ctx.log.prefix_term(log_prefix_len)?.unwrap_or(0),
            commit_len: ctx.commit_len,
            log_entries: ctx.log.entries(log_prefix_len)?,
        }))
    }

    fn new_commit_len<C: Command>(
        &self,
        ctx: &Context<'_, C>,
    ) -> Result<Option<LogIndex>, LogStorageError> {
        let mut lengths: Vec<_> = self.acked_length.values().copied().collect();
        lengths.push(ctx.log.len()); // need to check leaders own log too
        lengths.sort_unstable_by(|a, b| b.cmp(a));

        // value at index n/2 is held by at least n/2 + 1 nodes
        let majority_len = lengths[lengths.len() / 2];

        // only commit entries from the current term.
        // entries from earlier terms get committed automatically
        // when (if) messages from current term get committed
        if majority_len > ctx.commit_len && ctx.log.prefix_term(majority_len)? == Some(self.term) {
            info!("{} | Comitting! {}", self, majority_len);
            Ok(Some(majority_len))
        } else {
            Ok(None)
        }
    }

    fn on_command<C: Command>(
        self,
        ctx: &mut Context<'_, C>,
        cmd: C,
    ) -> Result<(NodeRaftState, StepOutput<C>), LogStorageError> {
        let entry = Entry {
            term: self.term,
            payload: Payload::Command(cmd),
        };
        // append returns the new log length
        let index = ctx.log.append(entry)? - 1;

        let output = StepOutput {
            msgs: self.replicate_log(ctx)?,
            commit_len: None,
            appended: Some((index, self.term)),
        };
        Ok((NodeRaftState::Leader(self), output))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::Leader;
    use crate::raft::log_storage::{LogStorage, LogStorageError};
    use crate::raft::state::NodeRaftState;
    use crate::raft::state::follower::Follower;
    use crate::raft::test_utils::{
        TEST_ELECTION_TIMEOUT, noop_entry, set_command, set_entry, test_raft,
    };
    use crate::raft::{AppendRequest, Committed, Event, NodeId, NodeOutput, RaftMsg};
    use crate::stm::KvCommand;

    fn expect_leader(state: NodeRaftState) -> Leader {
        match state {
            NodeRaftState::Leader(leader) => leader,
            other => panic!("expected a leader, got {}", other),
        }
    }

    #[test]
    fn leader_on_tick_sends_heartbeat() -> Result<(), LogStorageError> {
        let term = 2;
        let (mut raft, _, _) = test_raft(2);
        // an old entry, and the no-op this leader appended when it was elected
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(noop_entry(term))?;

        let leader = Leader::new(term, &raft.peers, raft.log_storage.len());
        let (new_state, out) = leader.act(raft.ctx(), Event::Tick, Instant::now())?;
        let expected_state =
            NodeRaftState::Leader(Leader::new(term, &raft.peers, raft.log_storage.len()));
        // stay in leader state
        assert_eq!(new_state, expected_state);
        // nothing new is committed on a tick
        assert_eq!(out.commit_len, None);
        // a new leader has the same sent_length (its log length) for all peers,
        // so it sends one heartbeat to all of them, without the log
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::All(RaftMsg::AppendRequest(AppendRequest {
                    leader_id,
                    term: message_term,
                    log_prefix_len: 2,
                    log_prefix_term: 2,
                    log_entries,
                    ..
                }))] if &**leader_id == "node0"
                    && *message_term == term
                    && log_entries.is_empty()
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }

    #[test]
    fn leader_on_tick_sends_one_msg_per_peer_if_log_lengths_differ() -> Result<(), LogStorageError>
    {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // node1 has only the first entry and rejects the first heartbeat,
        // node2 has not replied yet
        let (new_state, _) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: false,
                log_length: 1,
            }),
            Instant::now(),
        )?;

        let (_, out) = expect_leader(new_state).act(raft.ctx(), Event::Tick, Instant::now())?;

        assert_eq!(out.msgs.len(), 2, "unexpected msgs: {:?}", out.msgs);

        // sent_length is a HashMap, so the order of msgs is random:
        // look up each peer's request by its id
        let request_to = |peer: NodeId| {
            out.msgs.iter().find_map(|output| match output {
                NodeOutput::One((peer_id, RaftMsg::AppendRequest(request))) if *peer_id == peer => {
                    Some(request)
                }
                _ => None,
            })
        };

        // node1 only gets the entry it is missing
        let to_node1 = request_to("node1".into()).expect("no AppendRequest for node1");
        assert_eq!(to_node1.log_prefix_len, 1);
        assert_eq!(to_node1.log_entries.len(), 1);

        // node2 gets a heartbeat at the end of the log, not the whole log
        let to_node2 = request_to("node2".into()).expect("no AppendRequest for node2");
        assert_eq!(to_node2.log_prefix_len, 2);
        assert!(to_node2.log_entries.is_empty());
        Ok(())
    }

    #[test]
    fn leader_sets_sent_length_on_append_response() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);

        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: true,
                log_length: 3,
            }),
            Instant::now(),
        )?;

        let leader = expect_leader(new_state);
        assert_eq!(leader.term, term);
        assert!(out.msgs.is_empty());
        assert_eq!(out.commit_len, None);
        assert_eq!(leader.sent_length.get("node1"), Some(&3));
        // other peers keep their value
        assert_eq!(leader.sent_length.get("node2"), Some(&0));

        let (new_state, out) = leader.act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node2".into(),
                term,
                accepted: true,
                log_length: 1,
            }),
            Instant::now(),
        )?;

        let leader = expect_leader(new_state);
        assert!(out.msgs.is_empty());
        assert_eq!(out.commit_len, None);
        assert_eq!(leader.sent_length.get("node1"), Some(&3));
        assert_eq!(leader.sent_length.get("node2"), Some(&1));
        Ok(())
    }

    #[test]
    fn leader_does_not_count_rejected_append_response() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // node1 rejects: its log_length says nothing about matching entries,
        // so it must not count towards a commit
        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: false,
                log_length: 2,
            }),
            Instant::now(),
        )?;
        assert!(
            out.commit_len.is_none(),
            "unexpected commit_len: {:?}",
            out.commit_len
        );

        // node2 accepts with an empty log: only the leader has the entries,
        // that is not a majority of 3 nodes
        let (new_state, out) = expect_leader(new_state).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node2".into(),
                term,
                accepted: true,
                log_length: 0,
            }),
            Instant::now(),
        )?;
        assert!(
            out.commit_len.is_none(),
            "unexpected commit_len: {:?}",
            out.commit_len
        );

        // the leader steps back for node1, but node1 has confirmed nothing
        let leader = expect_leader(new_state);
        assert_eq!(leader.sent_length.get("node1"), Some(&1));
        assert_eq!(leader.acked_length.get("node1"), Some(&0));
        Ok(())
    }

    #[test]
    fn leader_resends_whole_log_to_follower_that_lost_its_log() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // node1 has both entries
        let (new_state, _) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: true,
                log_length: 2,
            }),
            Instant::now(),
        )?;

        // node1 restarts with an empty log and rejects the next request
        let (new_state, out) = expect_leader(new_state).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: false,
                log_length: 0,
            }),
            Instant::now(),
        )?;

        // the leader jumps back to node1's log_length, not just one entry back
        let leader = expect_leader(new_state);
        assert_eq!(leader.sent_length.get("node1"), Some(&0));
        assert_eq!(out.commit_len, None);
        // and resends the whole log to node1 only
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendRequest(AppendRequest {
                    log_prefix_len: 0,
                    log_entries,
                    ..
                })))] if &**recipient == "node1" && log_entries.len() == 2
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }

    #[test]
    fn leader_steps_back_one_entry_on_rejected_append_response() -> Result<(), LogStorageError> {
        let term = 2;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(1))?;
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // node1 accepted 2 entries
        let (new_state, _) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: true,
                log_length: 2,
            }),
            Instant::now(),
        )?;

        // node1 has a long log, but the entries do not match at the prefix
        let (new_state, out) = expect_leader(new_state).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: false,
                log_length: 5,
            }),
            Instant::now(),
        )?;

        // log_length is bigger, so the leader goes back by one entry
        let leader = expect_leader(new_state);
        assert_eq!(leader.sent_length.get("node1"), Some(&1));
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendRequest(AppendRequest {
                    log_prefix_len: 1,
                    log_prefix_term: 1,
                    log_entries,
                    ..
                })))] if &**recipient == "node1" && log_entries.len() == 2
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }

    #[test]
    fn leader_ignores_append_response_from_older_term() -> Result<(), LogStorageError> {
        let term = 2;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // a late reply to a request this node sent as leader of term 1:
        // it was checked against the log as it was back then
        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term: term - 1,
                accepted: true,
                log_length: 2,
            }),
            Instant::now(),
        )?;
        assert!(
            out.commit_len.is_none(),
            "unexpected commit_len: {:?}",
            out.commit_len
        );

        // the reply is ignored: the leader has not changed
        assert_eq!(
            expect_leader(new_state),
            Leader::new(term, &raft.peers, raft.log_storage.len())
        );
        Ok(())
    }

    #[test]
    fn leader_ignores_append_response_from_unknown_node() -> Result<(), LogStorageError> {
        let term = 1;
        // 3 nodes: the leader needs one real peer to commit
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        // a node that is not in the config, and a packet that claims to be from this node.
        // Before the fix, they got their own entries: with the leader that is 3 of 5
        let mut leader = Leader::new(term, &raft.peers, raft.log_storage.len());
        for sender in ["node9", "node0"] {
            let (new_state, out) = leader.act(
                raft.ctx(),
                Event::Msg(RaftMsg::AppendResponse {
                    sender: sender.into(),
                    term,
                    accepted: true,
                    log_length: 2,
                }),
                Instant::now(),
            )?;
            assert!(
                out.commit_len.is_none(),
                "unexpected commit_len: {:?}",
                out.commit_len
            );
            leader = expect_leader(new_state);
        }

        // only the peers from the config are tracked, and nothing changed for them
        assert_eq!(
            leader,
            Leader::new(term, &raft.peers, raft.log_storage.len())
        );
        Ok(())
    }

    #[test]
    fn leader_outputs_where_it_appended_a_command() -> Result<(), LogStorageError> {
        let term = 2;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(set_entry(1, "a", "1"))?;
        raft.log_storage.append(noop_entry(term))?;

        let leader = Leader::new(term, &raft.peers, raft.log_storage.len());
        let (new_state, out) = leader.act(
            raft.ctx(),
            Event::Command(set_command("b", "2")),
            Instant::now(),
        )?;
        expect_leader(new_state);
        // the third entry, so its index is 2
        assert_eq!(out.appended, Some((2, term)));
        assert_eq!(raft.log_storage.entry(2)?, Some(set_entry(term, "b", "2")));
        assert_eq!(out.commit_len, None);
        Ok(())
    }

    #[test]
    fn leader_outputs_commit_len_on_majority() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;
        raft.log_storage.append(set_entry(term, "b", "2"))?;

        // leader + node1 have all 3 entries: that is a majority of 3 nodes
        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: true,
                log_length: 3,
            }),
            Instant::now(),
        )?;
        assert_eq!(out.commit_len, Some(3));
        assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);

        // Raft::run applies it after the step, like this.
        // The noop is committed too, but it is not a command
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
        assert_eq!(
            raft.commit(3)?,
            Some(Committed {
                commit_len: 3,
                commands: expected,
            })
        );

        // node2 catches up, but nothing new gets committed
        let (_, out) = expect_leader(new_state).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node2".into(),
                term,
                accepted: true,
                log_length: 3,
            }),
            Instant::now(),
        )?;

        assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);
        assert!(
            out.commit_len.is_none(),
            "unexpected commit_len: {:?}",
            out.commit_len
        );
        assert_eq!(raft.commit_len, 3);
        Ok(())
    }

    #[test]
    fn leader_does_not_commit_without_majority_of_acks() -> Result<(), LogStorageError> {
        let term = 2;
        // 5 nodes: a majority is 3
        let (mut raft, _, _) = test_raft(4);
        raft.log_storage.append(set_entry(1, "x", "1"))?;
        raft.log_storage.append(noop_entry(term))?;

        // a new leader, created the same way as in Candidate::on_elected.
        // Only node1 confirms it has the whole log, node2..node4 never reply
        let (_, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term,
                accepted: true,
                log_length: 2,
            }),
            Instant::now(),
        )?;

        // the leader and node1 are 2 of 5 nodes, that is not a majority
        assert!(
            out.commit_len.is_none(),
            "unexpected commit_len: {:?}",
            out.commit_len
        );
        Ok(())
    }

    #[test]
    fn leader_keeps_acked_length_on_late_append_response() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let mut leader = Leader::new(term, &raft.peers, raft.log_storage.len());

        // node1 confirms 3 entries, then a late reply to an older request arrives
        for log_length in [3, 1] {
            let (new_state, _) = leader.act(
                raft.ctx(),
                Event::Msg(RaftMsg::AppendResponse {
                    sender: "node1".into(),
                    term,
                    accepted: true,
                    log_length,
                }),
                Instant::now(),
            )?;
            leader = expect_leader(new_state);
        }

        // what node1 confirmed does not go back
        assert_eq!(leader.acked_length.get("node1"), Some(&3));
        // what to send next follows the last reply
        assert_eq!(leader.sent_length.get("node1"), Some(&1));
        Ok(())
    }

    #[test]
    fn new_leader_starts_sent_length_at_its_log_length() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        raft.log_storage.append(noop_entry(term))?;
        raft.log_storage.append(set_entry(term, "a", "1"))?;

        let leader = Leader::new(term, &raft.peers, raft.log_storage.len());
        // the first guess: every peer has the whole log
        assert_eq!(leader.sent_length.len(), raft.peers.len());
        assert!(leader.sent_length.values().all(|&len| len == 2));
        // but no peer has confirmed anything yet
        assert_eq!(leader.acked_length.len(), raft.peers.len());
        assert!(leader.acked_length.values().all(|&len| len == 0));
        Ok(())
    }

    #[test]
    fn leader_steps_down_on_append_request_from_newer_term() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendRequest(AppendRequest {
                leader_id: "node1".into(),
                term: term + 1,
                log_prefix_len: 0,
                log_prefix_term: 0,
                commit_len: 0,
                log_entries: vec![],
            })),
            now,
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Follower(Follower {
                term: term + 1,
                election_deadline: now + TEST_ELECTION_TIMEOUT,
                leader_id: Some("node1".into()),
                voted_for: None,
            })
        );
        // the request is handled as a follower would handle it
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::AppendResponse {
                    term: 2,
                    accepted: true,
                    ..
                }))] if &**recipient == "node1"
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }

    #[test]
    fn leader_steps_down_on_append_response_with_newer_term() -> Result<(), LogStorageError> {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::AppendResponse {
                sender: "node1".into(),
                term: term + 1,
                accepted: false,
                log_length: 0,
            }),
            now,
        )?;

        assert_eq!(
            new_state,
            NodeRaftState::Follower(Follower::new(term + 1, now + TEST_ELECTION_TIMEOUT))
        );
        assert!(out.msgs.is_empty(), "unexpected msgs: {:?}", out.msgs);
        assert_eq!(out.commit_len, None);
        Ok(())
    }

    #[test]
    fn leader_steps_down_and_votes_on_vote_request_from_newer_term() -> Result<(), LogStorageError>
    {
        let term = 1;
        let (mut raft, _, _) = test_raft(2);
        let now = Instant::now();

        let (new_state, out) = Leader::new(term, &raft.peers, raft.log_storage.len()).act(
            raft.ctx(),
            Event::Msg(RaftMsg::VoteRequest {
                candidate_id: "node1".into(),
                term: term + 1,
                log_length: 0,
                log_term: 0,
            }),
            now,
        )?;

        let NodeRaftState::Follower(follower) = new_state else {
            panic!("leader should step down");
        };
        assert_eq!(follower.term, term + 1);
        assert_eq!(follower.voted_for, Some("node1".into()));
        assert!(
            matches!(
                out.msgs.as_slice(),
                [NodeOutput::One((recipient, RaftMsg::VoteResponse {
                    sender,
                    term: 2,
                    granted: true,
                }))] if &**recipient == "node1" && &**sender == "node0"
            ),
            "unexpected msgs: {:?}",
            out.msgs
        );
        Ok(())
    }
}
