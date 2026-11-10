use std::debug_assert_matches;

use electd::raft::{NodeOutput, Raft, event_stream};
use electd::stm::NodeRaftState;
use electd::types::{Event, RaftMsg};
use futures::StreamExt;
use tokio;

const CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

#[tokio::test]
async fn base_test() {
    let (_, app_msgs) = event_stream::<Event>();
    let (_, node_msgs) = event_stream::<Event>();
    let (output_sender, mut output) = event_stream::<NodeOutput>();

    let node_id = "node0".to_string();
    let term = 0;

    let mut raft = Raft::new_simple(
        node_id.clone(),
        vec!["node1".to_string(), "node2".to_string()],
        app_msgs.boxed(),
        node_msgs.boxed(),
        output_sender,
    );

    // on tick Leader should
    let res = raft.act_leader(0, Event::Tick).await;
    let expected_state = NodeRaftState::Leader { term: term };
    // stay in leader state
    debug_assert_eq!(res, expected_state);
    //send healthcheck to others
    let out = tokio::time::timeout(CHECK_TIMEOUT, output.next())
        .await
        .expect("timed out waiting for healthcheck output")
        .unwrap();
    debug_assert_matches!(
        out,
        NodeOutput::All(RaftMsg::AppendRequest {
            leader_id,
            term: message_term,
            ..
        }) if leader_id == node_id && message_term == term
    )
}
