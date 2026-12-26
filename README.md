# Distributed Key-Value Store with Raft Consensus

A Go key-value store with fixed membership, TCP RPC, durable replication and retry-safe Get and Put. Built on the [CMU Fall 2021 P2](https://github.com/CMU-440-F21/P2) starter and its simulated RPC tests. The TCP service, durable journal, client, workload and additional tests are in this repository.

## Run locally

Use Go on macOS or Linux. From the repository root, run these commands in Bash. Use a fresh directory for a new cluster. To recover an existing cluster, reuse its directory and peer ordering.

```bash
cd src/github.com/cmu440
bin=$(mktemp -d)
data=$(mktemp -d)
go build -o "$bin/node" ./cmd/node
go build -o "$bin/client" ./cmd/client
peers=127.0.0.1:9100,127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103,127.0.0.1:9104
pids=()
for i in 0 1 2 3 4; do
  "$bin/node" -id "$i" -peers "$peers" -wal "$data/$i.wal" -batch 64 &
  pids+=("$!")
done
"$bin/client" -peers "$peers" -id put-alice-1 put alice 10
"$bin/client" -peers "$peers" get alice
```

The expected output is `OK` followed by `10`. Stop the nodes with `kill "${pids[@]}"`. Restart the same five processes with the same WAL files to recover. Use a unique ID per logical operation. To retry after an uncertain outcome, repeat the exact operation with the same ID. The Go client generates IDs and preserves them across internal retries.

## How requests complete

- A leader appends both reads and writes. A request completes after quorum replication and ordered application. A minority leader cannot serve a fresh read on its own. A five-node cluster needs three reachable voters.
- Each follower has a dedicated replication worker. While an RPC is outstanding, new proposals accumulate. The next RPC copies up to the batch limit. A mismatch backs up the starting position. Only a quorum for a current-term entry advances the leader's commit index.
- Nodes sync term, vote, log changes and commit progress to a checksummed write-ahead log. Recovery replays committed operations in order to rebuild values and cached responses. A newly elected durable leader appends a current-term barrier to commit inherited history. Incomplete tail records are discarded. Checksum errors prevent startup.
- The replicated state machine remembers the first result per request ID, including missing keys and read values. A retry cannot reapply an old write after a newer write. Reusing an ID for a different operation returns an error.

## Validation and performance

Run from `src/github.com/cmu440`.

```bash
go test -race ./... -count=1
go vet ./...
go run ./cmd/bench -clients 32 -writes 2000 -rounds 3
```

The original simulator tests cover elections, agreement, loss of quorum and concurrent proposals. Added tests cover durable votes, conflicting suffix replacement, torn tails, checksum corruption, abrupt process death, leader failover, whole-cluster restart and duplicate requests. A seeded five-node test isolates a leader or random peer, varies client timing and exhaustively checks each eight-operation single-key history for a legal sequential order respecting real time. These bounded checks provide evidence, not a general proof.

The benchmark uses five independent Raft instances in one Go process on one Mac, separate synced WAL files and loopback TCP. Each fresh cluster receives 32 warmup writes and 2,000 measured writes from 32 concurrent workers over 256 keys with 64-byte values. Timing includes client RPC and retries. Batch size limits entries per follower RPC. Runs alternate order within pairs. Other development and test work ran on the same host during measurement.

| Round | Batch 1 writes/s | Batch 1 p99 ms | Batch 64 writes/s | Batch 64 p99 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 | 57.89 | 628.66 | 201.16 | 328.40 |
| 2 | 55.61 | 747.61 | 205.27 | 248.07 |
| 3 | 59.02 | 623.92 | 196.27 | 250.49 |
| Median | 57.89 | 628.66 | 201.16 | 250.49 |

Median throughput rose **247.5%** with batching. Latency figures in the median row are medians of per-run p99s. The median-throughput batched run achieved **201.16 writes/s at 328.40 ms p99**. Results describe this local workload only.

## Scope

Use a trusted private network. RPCs are unauthenticated and unencrypted. Membership is static. Each node needs exclusive access to its WAL and intact storage. No snapshots, log compaction or request-cache eviction are implemented, so storage and memory grow with request history. The course-compatible `NewPeer` uses volatile storage. The node executable requires a WAL path. The original course handout and submission script are retained for reference. Build the full module for the extended implementation.
