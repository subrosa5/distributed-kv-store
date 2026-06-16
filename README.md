# Distributed KV Store

A production-grade distributed key-value store written entirely in Go, built on the **Raft consensus algorithm**. It provides strong consistency guarantees, automatic leader election, log replication, crash recovery, and a real-time web dashboard.

```
┌──────────────────────────────────────────────────┐
│                  Client (kvctl / HTTP)            │
└───────────────────────────┬──────────────────────┘
                            │ REST API
          ┌─────────────────▼──────────────────┐
          │              Leader Node            │
          │  ┌──────────┐   ┌───────────────┐  │
          │  │ Raft Core│──▶│  KV State     │  │
          │  │(elections│   │  Machine      │  │
          │  │  + log   │   │  (in-memory)  │  │
          │  │ replicate│   └───────────────┘  │
          │  └────┬─────┘                      │
          │       │  AppendEntries RPC          │
          └───────┼────────────────────────────┘
                  │
       ┌──────────┴──────────┐
       ▼                     ▼
  Follower Node         Follower Node
  (replicates log)      (replicates log)
```

## Features

- **Raft Consensus** — complete implementation of leader election, log replication, and commitment rules per the original Raft paper
- **Persistent WAL** — every Raft log entry is durably written to disk; nodes rebuild state on restart without external coordination
- **Automatic Failover** — a new leader is elected within 150–300 ms of a leader failure
- **REST API** — standard HTTP/JSON interface for all key-value operations
- **Web Dashboard** — real-time cluster status, key browser, and Raft log viewer powered by [htmx](https://htmx.org)
- **CLI client** — `kvctl` for scripting and quick inspection
- **Single binary** — no runtime dependencies; one port per node handles Raft RPC, REST API, and the web UI
- **Docker Compose** — spin up a full 3-node cluster with one command

## Architecture

| Layer | Implementation |
|---|---|
| Consensus | Raft (leader election, log replication, commit rules) |
| Persistence | Newline-delimited JSON log replayed on startup |
| Transport | HTTP/JSON — zero external dependencies |
| State machine | In-memory `map[string]string`, rebuilt from log |
| API | Go 1.22 `net/http` with method+path routing |
| Web UI | `html/template` + htmx (CDN) — no build step |
| CLI | Pure `flag` package — no framework |

## Quick Start

### Single node (development)

```bash
git clone https://github.com/subrosa5/distributed-kv-store
cd distributed-kv-store
make dev
# Open http://localhost:8001
```

### 3-node cluster (three terminals)

```bash
make run-node1   # terminal 1
make run-node2   # terminal 2
make run-node3   # terminal 3
```

### Docker Compose

```bash
make cluster
# node1 → http://localhost:8001
# node2 → http://localhost:8002
# node3 → http://localhost:8003
```

## REST API

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/keys` | List all keys |
| `GET` | `/api/keys/{key}` | Get a value |
| `PUT` | `/api/keys/{key}` | Set a value (`{"value":"..."}`) |
| `DELETE` | `/api/keys/{key}` | Delete a key |
| `GET` | `/api/status` | Node status (state, term, leader, …) |
| `GET` | `/api/log` | Full Raft log |

```bash
# Set
curl -X PUT http://localhost:8001/api/keys/hello \
     -H 'Content-Type: application/json' \
     -d '{"value":"world"}'

# Get
curl http://localhost:8001/api/keys/hello

# Status
curl http://localhost:8001/api/status | jq
```

### Error handling

Writes sent to a non-leader node return `421 Misdirected Request` with an `X-Raft-Leader` header indicating the current leader ID. Clients can use this to redirect.

## CLI — kvctl

```bash
# Build
go build -o bin/kvctl ./cmd/kvctl

./bin/kvctl --addr http://localhost:8001 set city Moscow
./bin/kvctl --addr http://localhost:8001 get city
./bin/kvctl --addr http://localhost:8001 list
./bin/kvctl --addr http://localhost:8001 status
./bin/kvctl --addr http://localhost:8001 log
./bin/kvctl --addr http://localhost:8001 delete city
```

## Web Dashboard

Visit `http://localhost:8001` to see:

- **Cluster status bar** — current state (leader/follower/candidate), term, commit index, and key count, refreshed every 2 s via htmx polling
- **Key-Value Browser** — live table of all keys with inline delete; set new keys via the form
- **Raft Log Viewer** — scrollable log of all committed entries, newest first

## Raft Implementation Details

The consensus module in `internal/raft/` faithfully implements the safety properties from the Raft paper (§5):

- **Leader election** — randomised election timeouts (150–300 ms) prevent split votes. Candidates request votes from all peers concurrently and become leader upon receiving a majority.
- **Log replication** — the leader's heartbeat loop (50 ms) drives `AppendEntries` to all followers. Conflicting entries are detected via the `prevLogIndex`/`prevLogTerm` consistency check and truncated before appending.
- **Commitment** — an entry is committed only after it has been durably stored on a majority of nodes in the *current* term, preventing the subtle "ghost commit" scenario from §5.4.2.
- **Persistence** — every appended log entry is `fsync`-ed to `<data-dir>/<node-id>/raft.log`. On restart the node replays the log to rebuild its state machine and resumes participation as a follower.

### Known limitations (scope of a portfolio project)

- No log compaction / snapshotting — long-lived clusters will accumulate log entries
- No membership changes — cluster topology is static at startup
- No TLS — transport is plaintext HTTP

## Project Structure

```
.
├── cmd/
│   ├── node/          Entry point for a cluster node
│   └── kvctl/         Command-line client
├── internal/
│   ├── raft/
│   │   ├── node.go    Raft state machine (election, replication, commit)
│   │   ├── log.go     Persistent log (WAL)
│   │   └── rpc.go     RPC types + HTTP transport
│   ├── store/
│   │   └── kv.go      In-memory key-value state machine
│   └── server/
│       ├── server.go  HTTP server (Raft RPC + REST API)
│       ├── ui.go      Web dashboard handlers
│       └── templates/ HTML templates (htmx)
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

## Tech Stack

- **Language** — Go 1.22+ (zero external dependencies)
- **Consensus** — custom Raft implementation
- **Transport** — `net/http` (standard library)
- **Persistence** — `os` file I/O with `fsync`
- **Web UI** — `html/template` + htmx 2.x (CDN)
- **Container** — multi-stage Docker build → ~8 MB scratch image

## License

MIT
