use std::fmt::Debug;

pub enum NodeRaftState {
    Leader,
    Candidate { term: i32 },
    Follower,
}

enum RaftSTM {
    Stable,
    Election,
    Elected,
}

//  futures::stream::select(local, remote);
// term
