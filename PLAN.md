# StrataDB build plan

[Quickstart](README.md) · [Design and operation rules](docs/design.md)

The core server, workloads and demos are implemented. The full-duration disk matrix is still open. See the [measured results](docs/benchmarks.md). For learning, revisit the milestones in order and answer each question before reading the implementation.

## M1

### Make concurrent updates predictable

**First exercise.** Draw a table with the key, value and revision after each step. Start empty, put `deploy/api=v41`, then let two writers submit different values with expected revision 1. Predict both possible histories. This becomes the first concurrency test.

For the first coding session, use these checks in order against one fresh store.

| Action | Expected observation |
| --- | --- |
| Read `deploy/api` | The key is missing. |
| Put an empty byte slice at `deploy/api` | The key exists with an empty value at revision 1. |
| Overwrite with the bytes of `v41` | The same key now has revision 2. |
| Change the input slice to `v42` without calling Put | A fresh read still returns `v41` at revision 2. |
| Change the slice returned by Get, then read again | The stored bytes and revision are unchanged. |

- [x] **1.1** Initialize the Go module and build `internal/kv` using only the standard library. Implement `Put` and `Get` with a map and a mutex. Copy value bytes on input and output. Test missing keys, empty values, overwrites, size limits and caller mutation.
- [x] **1.2** Add `Delete` and `CompareAndSwap` using the [revision rules](docs/design.md#operations). Keep comparison and mutation inside one critical section. Test create-if-absent, stale revisions, deletion and recreation.
- [x] **1.3** Release 100 goroutines from a common start signal with the same expected revision. Assert one winner, 99 conflicts, one revision increment and a final value matching the winner. Add CI for formatting, vet and the race detector.

**Pass when** `go vet ./...` and `go test -race -count=20 ./internal/kv` pass. The test must accept any winner and use no sleeps to influence scheduling.

**Explain** why two independently locked calls to `Get` and `Put` can still lose an update.

## M2

### Recover a standalone database

- [x] **2.1** Write a short byte layout for one WAL record. Implement encoding, decoding, length validation and checksums. Fuzz the decoder with truncated and malformed inputs.
- [x] **2.2** Serialize writes, sync each mutation command before applying it, and replay the log on open. Lock the directory against a second writer. Reject a directory created in cluster mode.
- [x] **2.3** Test every byte cut in a final record. Recover the valid prefix, append another complete record and reopen again. A complete record with a bad checksum must produce a clear failure.
- [x] **2.4** Use a child process and a separate test controller. Kill the child before sync, after sync before reply, and after reply. Keep a controller-side record of acknowledged unique keys. Inject a sync error and assert the process stops serving writes.

**Pass when** every acknowledged write survives restart, a deleted key stays deleted, and the next revision is correct. An unanswered write can be present. Show that possibility in a test.

**Explain** why successful file writes and successful client acknowledgments can happen at different times.

## M3

### Release a usable single-node server

- [x] **3.1** Define the [five RPCs](docs/design.md#operations) in Protobuf. Pin the Go generators and document regeneration. Add a server with bounded messages, cancellation, graceful shutdown and clear validation errors.
- [x] **3.2** Build the Go client and CLI. Make CAS conflicts, missing keys, unreachable servers and uncertain write outcomes distinguishable. Support deadlines on every command.
- [x] **3.3** Run an end-to-end test against a real subprocess on an ephemeral loopback port. Exercise all commands, restart with the same directory and verify the previous state. Add the single-node quickstart to the README.

**Pass when** a fresh checkout can run `make demo-single` to start the server, race two clients, restart it and read the winner. Add a small Go benchmark for sequential loopback reads and synced writes. Save this early baseline before adding Raft.

**Explain** what a client can safely do after losing the reply to a write.

## M4

### Run three replicas

- [x] **4.1** Wrap the M1 state machine in a [Raft FSM](https://pkg.go.dev/github.com/hashicorp/raft#FSM). Encode versioned commands and return typed results. Implement snapshot and restore for the map. Reject unknown command formats. Standalone WAL code stays outside this path.
- [x] **4.2** Start three local processes with stable IDs, independent durable stores and separate peer and client ports. Bootstrap a new cluster once from one designated node with the full voter list. Reopen existing state on restart.
- [x] **4.3** Route reads and mutations through the leader's replicated command path. Evaluate CAS when the command applies. Bound outstanding requests and distinguish a pre-submission redirect from a proposal whose outcome is unknown.
- [x] **4.4** Add local status, leader discovery, structured logs and a test controller that polls for conditions with deadlines. Capture node logs on failure. Provide a Compose topology for manual experiments.

**Pass when** the CLI works from any seed address in a healthy cluster, a replacement leader serves a confirmed value after the original leader stops, and one remaining voter cannot acknowledge new writes or serve successful data reads in isolation.

**Explain** the difference between proposing, committing, applying and acknowledging a command.

## M5

### Recover from a snapshot under load

- [x] **5.1** Verify the snapshot preserves values, per-key revisions and the global revision even when every key has been deleted. Run concurrent writes during snapshot persistence with the race detector enabled.
- [x] **5.2** Stop a follower, write enough data to snapshot and remove the log entries it missed, then restart it. Capture evidence that it installed a snapshot and applied later commands.
- [x] **5.3** Restart all three processes from their original directories. Check the last known values and perform a CAS based on a revision read before restart. Test invalid snapshots in an isolated restore test.

**Pass when** all three replicas converge. Quiesce client traffic, apply a final marker command, then compare a deterministic digest of sorted keys, bytes, per-key revisions and the global revision at that marker. Expose the digest to the test harness only.

**Explain** why the last deleted key's revision still matters when the database is empty.

## M6

### Make failures reproducible

- [x] **6.1** Record invocation and return times in one controller, with operation IDs, seed, inputs, outputs, leader changes and errors. Use disposable data directories. Implement process termination and controllable peer links that can isolate a node while its client port remains reachable.
- [x] **6.2** Automate the following scenarios. Start with one seed, then repeat with different timings. Keep the failing seed and a timeline whenever an assertion fails.

| Experiment | Required observation |
| --- | --- |
| Race two clients, then kill the leader | One CAS wins with both replies observed. A fresh leader returns the winner. |
| Kill the leader during unique-key writes | The majority resumes progress. Every acknowledged key is readable with its original value. |
| Isolate the old leader | After a majority-side update succeeds, a new read sent directly to the isolated node cannot succeed with stale data. |
| Stop two voters | Fresh data requests cannot succeed until a majority returns. Client calls have bounded deadlines. |
| Drop the response after commit | The client reports an unknown outcome. The harness observes the change once and no automatic replay. |
| Heal all links and restart the stopped nodes | A final marker and matching state digests demonstrate convergence. |

- [x] **6.3** Write a small, independent sequential model and check short concurrent histories with [Porcupine](https://github.com/anishathalye/porcupine). Include the global revision in the model, so operations on different keys can interact. Feed it a deliberately stale read to verify the checker catches it.
- [x] **6.4** For the first checker runs, use complete histories. Preserve uncertain operations in fault traces and report those traces separately until the model supports pending operations. Never count a checker timeout or inconclusive trace as a pass.
- [x] **6.5** Package the [two-minute demo](README.md#the-two-minute-demo) as `make demo`. Print the winning revision, failure timeline, acknowledged and uncertain counts, verification results and artifact path. Exit nonzero on violated assertions.

**Pass when** a fresh checkout can run the demo and `make test-faults` repeatedly. Include successful and deliberately invalid example histories in the test suite. Passing finite histories is evidence about those runs, with no general proof of correctness.

**Explain** how all replicas could eventually agree on a value even though a client previously saw an illegal read.

## M7

### Publish measured results

- [x] **7.1** Build a repeatable benchmark client. Collect completed operations per second, client-observed p50/p95/p99 latency by operation, errors, unknown outcomes, CPU, resident memory and log growth. Instrument leader changes and snapshots.
- [ ] **7.2** Compare standalone mode and three local voters on the same machine and commit, with sync enabled. Start with 10,000 preloaded keys, 256-byte values, a uniform key distribution and 1, 8 and 32 clients. Run a 95% read mix, a 50% read mix and pure writes. Use fixed seeds, 10 seconds of warm-up, 60 seconds of measurement and three repetitions. Bound disk use and clean up benchmark-owned data between trials.
- [x] **7.3** Separately repeat leader failure during continuous writes. Measure the time from killing the leader to the first acknowledged write **issued after the kill**. Report the distribution, retry policy and stalled requests alongside steady-state results.
- [x] **7.4** Use a Go CPU or heap profile to choose one optimization. Change one variable, rerun correctness checks and compare before and after, including any regressions.
- [x] **7.5** Publish a quickstart, diagram, short demo recording, benchmark command, machine specifications, Go version, commit, raw results and limitations. Credit the Raft library and identify the original Go code. Use measured numbers in the résumé.

**Pass when** another developer can reproduce the demo and benchmark with documented commands and distinguish single-host results from independent-machine results.

**Explain** the cost of ordering every read through Raft and how you measured it.

## Storage engine extension

Budget another **35–60 hours** once M7 gives you a comparison point. Start in standalone mode. The [LevelDB implementation notes](https://github.com/google/leveldb/blob/main/doc/impl.md) are useful background on sorted tables and compaction.

1. **Sorted tables.** Flush a bounded in-memory write buffer to immutable files sorted by key (SSTables). Store revisions, checksums, deletion markers and a sparse index. Compare random operation sequences against the M1 map.
2. **Crash-safe publication.** Track active files, the global revision and the covered WAL position in a manifest. Sync tables before publishing the manifest, persist the directory changes, then retire covered WAL segments. Inject crashes at every transition.
3. **Compaction.** Merge overlapping tables while preserving the newest version. Keep deletion markers until no older table can expose a value. Test deletion, compaction and restart together.
4. **Bloom filters.** Measure missing-key lookups with filters on and off. Verify every inserted key remains discoverable. Report memory overhead, false positives and disk reads avoided.
5. **Optional cluster integration.** Keep Raft snapshots and its log as the recovery authority. Treat local tables as rebuildable state, then rerun M5–M7 against both engines.

## Working with AI

To practice rebuilding M1 on a scratch branch, use this narrow brief.

> Read StrataDB's design and implement only task 1.1. Start with tests for missing versus empty values, revision increments and slice ownership. Show me a failing test, then implement the smallest Go solution and run it with the race detector. Trace one overwrite through the code and explain which bytes the caller owns. Leave persistence and networking for later.

For each subsequent task, predict the test outcome before running it. Change one condition yourself and check the result. Keep a short note on the tradeoff, the bug the test catches and the evidence you would show in an interview.
