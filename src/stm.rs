enum NodeState {
    Leader,
    Candidate,
    Follower,
}

enum RaftSTM {
    Stable,
    Election,
    Elected,
}

//  futures::stream::select(local, remote);
