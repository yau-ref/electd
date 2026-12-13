# electd

[![CI](https://github.com/yau-ref/electd/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/yau-ref/electd/actions/workflows/ci.yml)

electd is a Rust implementation of the [Raft](https://raft.github.io/) consensus algorithm,
with a minimal key-value store on top.
Use it as a library or run it as a standalone service.

As a service, a cluster of nodes elects a leader. The leader replicates a log of commands to the other nodes.
Each node applies committed commands to its own key-value store.
Clients read and write keys through an HTTP API.

As a library, Raft is generic over the command type, so it can drive any state machine.

## Quick start

Build the project and start three nodes in three terminals. Run them from the repository root,
because each node reads `config.toml` from the current directory.
The comments in `config.toml` explain every setting.

```sh
ELECTD_ID=node0 ./target/release/electd
ELECTD_ID=node1 ./target/release/electd
ELECTD_ID=node2 ./target/release/electd
```
Then you can try following request to put and get some value:

```sh
http --follow PUT localhost:8080/kv/greeting value=hello # 202 Accepted
http localhost:8081/kv/greeting                          # {"value": "hello"}
```

Find more examples bellow.

## What works now

- **Leader election** with random timeouts and votes that survive restarts
- **Log replication** that repairs follower logs until they match the leader's log
- **Commit** once a majority has an entry from the leader's current term
- **Log storage** in RocksDB or in memory
- **Key-value state machine** in RocksDB that does not apply entries twice after a restart
- **HTTP API** on every node, with writes redirected to the leader
- **Idempotency keys** for writes
- **Graceful shutdown** on Ctrl+C or SIGTERM
- **Tests** for each role, for a simulated cluster with network splits and end to end with 3 processes

## Design principles

- **Raft logic is a state machine of roles.** A node is always a `Follower`, a `Candidate` or a `Leader`.
  Each event can move it to another role.
  Do not confuse this with the Raft *replicated state machine*,
  which applies committed commands (e.g. the key-value store).
- **Roles do no I/O.** Each role takes one event and the current time
  and returns the next role and the output. 
  The step function is not async and it never reads the clock: the caller passes the current time.
  So a test can call it directly with any role, event and time and then check the result.
  It does not need Tokio, real timers or sockets.
  The test cluster uses this to deliver messages by hand and split the network at any point.
- **One event loop.** Ticks, messages from peers and client commands are merged into one stream.
  Raft handles them one at a time, so it needs no locks.
- **Persistence.** After each event, the node saves its term, vote and new log entries to disk
  before it sends any messages or commits any entries.
- **Each role owns its data.** The three roles are separate types - old data cannot leak into the new one.
- **Replaceable parts.** Raft, the transport and the state machine output talk to each other
  through Tokio `mpsc` channels.
  The transport and the state machine are pluggable: `Node::new` takes any `Transport`
  and the sender for committed commands (`Committed` batches).
  Log storage is a trait (`LogStorage`).
  A command can be any type that follows requirements (see api).
- **Stop on failure** 
  When storage or a channel fails, the node stops instead of running in a broken state.
  One cancellation token stops Raft, the transport and the HTTP API together.

### HTTP API

The examples use [HTTPie](https://httpie.io).

```sh
http localhost:8080/status                               # OK
http localhost:8080/leader                               # {"leader_id": "node1"}
http --follow PUT localhost:8080/kv/greeting value=hello # 202 Accepted
http localhost:8082/kv/greeting                          # {"value": "hello"}
http localhost:8080/kv                                   # {"greeting": "hello"}
http --follow DELETE localhost:8080/kv/greeting          # 202 Accepted
```

| Method | Path | What it does |
|---|---|---|
| `GET` | `/status` | Returns `OK` when the node is up. |
| `GET` | `/leader` | Returns the known leader or `null`. |
| `GET` | `/kv` | Returns all keys and values on this node. |
| `GET` | `/kv/{key}` | Returns `{"value": "..."}` for one key. |
| `PUT` | `/kv/{key}` | Sets a key. The body is `{"value": "..."}`. |
| `DELETE` | `/kv/{key}` | Deletes a key. |

Writes go to the leader. Reads come from the node you ask.

`GET` requests have an optional `Leader-Only` header. With `Leader-Only: true` only the leader serves the read.
A follower redirects it to the leader:
```sh
http --follow localhost:8081/kv/greeting Leader-Only:true # {"value": "hello"}, from the leader
```
These reads are still not linearizable. A leader that has lost its role without knowing it can return stale data.

`PUT` and `DELETE` have an optional `Idempotency-Key` header which allows providing request idempotency key.
So a client can retry a write safely:
```sh
http --follow PUT localhost:8080/kv/greeting Idempotency-Key:3f2a9c value=hello # 202 Accepted, applied
http --follow PUT localhost:8080/kv/greeting Idempotency-Key:3f2a9c value=hello # 202 Accepted, skipped
```

## Library API

`electd` is a binary and a library.
The binary (`src/main.rs`) connects the library parts.

| Module | Contents |
|---|---|
| `raft` | The Raft core: `Raft`, messages, log entries, `Timeouts`, errors. |
| `raft::log_storage` | The `LogStorage` trait, `MemLogStorage`, `RocksDbLogStorage`. |
| `node` | `Node`: runs Raft and a transport as one unit. |
| `io`, `io::udp` | `Transport`, `Peer`, `event_stream` and the UDP transport. |
| `stm` | State machines: `RocksDbKvStm`, `RocksDbKvReader`, `LoggingStm`. |
| `kv` | `KvCommand`: the commands of the key-value store. |
| `api::http` | `start_http_api`: the HTTP API. |
| `conf` | `ElectdConfig`: the format of `config.toml`. |
| `logger` | `init_logger`. |

### Examples

- [`examples/counter.rs`](examples/counter.rs) - a replicated counter. It starts 3 nodes in one process
  with logs in memory and a UDP transport. Run it with `cargo run --example counter`
- [`src/main.rs`](src/main.rs) - full key-value service with RocksDB and HTTP API
