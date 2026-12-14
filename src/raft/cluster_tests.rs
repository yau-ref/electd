//! Tests with several nodes in one cluster, see [`TestCluster`].

use crate::raft::log_storage::LogStorageError;
use crate::raft::test_utils::{TestCluster, noop_entry, set_command, set_entry};

#[test]
fn cluster_elects_one_leader_and_commits() -> Result<(), LogStorageError> {
    let mut cluster = TestCluster::new(5);

    // only the clock of node0 passes the election timeout, so only node0 starts an election
    cluster.pass_election_timeout(0);
    cluster.tick(0)?;
    cluster.deliver_all()?;
    assert_eq!(cluster.leaders(), [(0, 1)]);

    cluster.command(0, set_command("a", "1"))?;
    cluster.deliver_all()?;
    // the leader commits when a majority has the entry
    assert_eq!(cluster.committed(0), [set_command("a", "1")]);

    // followers learn the new commit length from the next heartbeat
    cluster.tick(0)?;
    cluster.deliver_all()?;
    for index in 0..5 {
        assert_eq!(
            cluster.committed(index),
            [set_command("a", "1")],
            "node{} committed something else",
            index
        );
    }
    Ok(())
}

/// Two candidates split the votes, so no one wins term 1.
/// The first one to time out starts term 2 right away and wins it.
#[test]
fn split_vote_ends_when_a_candidate_times_out() -> Result<(), LogStorageError> {
    let mut cluster = TestCluster::new(4);
    // each candidate reaches one other node only, so both get 2 of 4 votes
    cluster.partition(&[&[0, 2], &[1, 3]]);
    cluster.pass_election_timeout(0);
    cluster.pass_election_timeout(1);
    cluster.tick(0)?;
    cluster.tick(1)?;
    cluster.deliver_all()?;
    cluster.heal();
    assert!(cluster.leaders().is_empty());

    cluster.pass_election_timeout(0);
    cluster.tick(0)?;
    cluster.deliver_all()?;
    assert_eq!(cluster.leaders(), [(0, 2)]);
    Ok(())
}

/// A network split leaves the old leader in the minority, and the majority elects a new one.
/// For a while two nodes think they lead, but only the one with a majority can commit.
/// After the split heals, the old leader steps down and drops its uncommitted entry.
#[test]
fn split_brain_old_leader_cannot_commit_and_steps_down() -> Result<(), LogStorageError> {
    let mut cluster = TestCluster::new(5);
    cluster.pass_election_timeout(0);
    cluster.tick(0)?;
    cluster.deliver_all()?;
    cluster.command(0, set_command("a", "1"))?;
    cluster.deliver_all()?;
    // a heartbeat, so the followers commit too
    cluster.tick(0)?;
    cluster.deliver_all()?;
    assert_eq!(cluster.leaders(), [(0, 1)]);

    // the old leader node0 is in the minority
    cluster.partition(&[&[0, 1], &[2, 3, 4]]);

    // node1 gets the entry, but 2 of 5 nodes are not a majority
    cluster.command(0, set_command("b", "old"))?;
    cluster.deliver_all()?;
    assert_eq!(cluster.log(1)?.last(), Some(&set_entry(1, "b", "old")));
    for index in 0..2 {
        assert_eq!(
            cluster.committed(index),
            [set_command("a", "1")],
            "node{} committed b=old",
            index
        );
    }

    // the majority elects node2 in term 2, and node2 commits its own entry
    cluster.pass_election_timeout(2);
    cluster.tick(2)?;
    cluster.deliver_all()?;
    cluster.command(2, set_command("b", "new"))?;
    cluster.deliver_all()?;
    cluster.tick(2)?;
    cluster.deliver_all()?;

    // split brain: two nodes think they lead, but in different terms
    assert_eq!(cluster.leaders(), [(0, 1), (2, 2)]);
    for index in 2..5 {
        assert_eq!(
            cluster.committed(index),
            [set_command("a", "1"), set_command("b", "new")],
            "node{} did not commit b=new",
            index
        );
    }

    // after the split heals, the next heartbeat of node2 reaches node0 and node1
    cluster.heal();
    cluster.tick(2)?;
    cluster.deliver_all()?;

    assert_eq!(cluster.leaders(), [(2, 2)]);
    let expected_log = [
        noop_entry(1),
        set_entry(1, "a", "1"),
        noop_entry(2),
        set_entry(2, "b", "new"),
    ];
    for index in 0..5 {
        assert_eq!(cluster.log(index)?, expected_log, "log of node{}", index);
        assert_eq!(
            cluster.committed(index),
            [set_command("a", "1"), set_command("b", "new")],
            "node{} committed something else",
            index
        );
    }
    Ok(())
}
