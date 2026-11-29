//! Tests with several nodes in one cluster, see [`TestCluster`].

use crate::raft::log_storage::LogStorageError;
use crate::raft::test_utils::{TestCluster, set_command};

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
