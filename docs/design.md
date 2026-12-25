# StrataDB design notes

[Overview](../README.md) · [Build checklist](../PLAN.md)

## Operations

The first client is a deployment tool. It needs to read a version, publish a change and detect when someone else changed the same key first. That last operation is **compare-and-swap** (CAS).

| RPC | CLI | Contract |
| --- | --- | --- |
| `Get(key)` | `get` | Return the bytes and their revision, or a distinct missing-key result. |
| `Put(key, value)` | `set` | Replace the value, even if identical, and return its new revision. |
| `Delete(key)` | `del` | Remove an existing key and return the deletion revision. An absent key returns `deleted=false` and makes no change. |
| `CompareAndSwap(key, expected, value)` | `cas` | Atomically check the revision and replace on a match. Return the new revision on success or the current revision on conflict. |
| `Status()` | `cluster status` | Query each node for its local role, leader hint, term and log progress. These observations can lag. |

Use nonempty UTF-8 keys up to 1 KiB and opaque values up to 64 KiB. Empty values are valid. Validate sizes before allocating large buffers or appending commands. These are initial project limits.

Keep a database-wide unsigned 64-bit revision counter. Start at zero and increment once for each successful mutation. A live key stores the revision of its last change. Missing keys compare as zero, so CAS with expected revision zero means “create if absent.” A failed CAS consumes no revision. Deleting and recreating a key cannot reuse its old positive revision. Other keys can cause gaps in a key's revision sequence.

To see why revisions matter, start with an empty database. Put A, put B, delete A, then recreate A. The new A is at revision 4. A client still holding revision 1 must lose its CAS. The next successful mutation gets revision 5.

## One set of rules, two durability paths

The state machine is the Go code that turns one ordered command into a result and the next database state. With the same starting state and commands, every replica must return the same results. Keep the clock, network, random IDs and filesystem decisions out of this code.

```text
                          CLI / Go client
                                 |
                           gRPC service
                                 |
                      select mode at startup
                   /                           \
          standalone                         cluster
     serialized mutations              leader proposes command
     local WAL + file sync             Raft commits on a majority
                   \                           /
                     same operation rules
                        on each node
                              |
                   storage + revision counter
```

### Standalone mode

The [LSM engine](lsm.md) evaluates conditional writes under its writer lock and logs successful mutations. The default memory engine follows the sequence below.

Serialize mutations across append, sync and application. Append each valid mutation command to a write-ahead log (WAL), sync it, then apply and return its result. Replay commands in file order, including conditional operations. Reads use the synchronized in-memory state. A process can crash after sync and before replying, so an unanswered command can survive.

Use versioned, length-delimited records with a header checksum and a separate body checksum. Validate the header and length bound before trusting the body size. On restart, validate records before applying them. Repair only an incomplete final append, truncating to the last valid boundary before accepting new writes. Reject damaged complete records and unsupported formats. On append or sync failure, stop serving and require recovery. Continuing could put memory and disk in different orders.

### Cluster mode

Use a fixed group of three voters. Integrate [HashiCorp Raft](https://pkg.go.dev/github.com/hashicorp/raft) for elections, peer transport and log replication. Use [raft-boltdb/v2](https://pkg.go.dev/github.com/hashicorp/raft-boltdb/v2) for Raft log entries and persistent metadata, with file-backed snapshots. Keep synchronous persistence enabled. Each node owns a stable ID, its own data directory, and separate client and peer addresses.

1. The leader validates a request and submits a versioned command to Raft. A follower returns a leader hint when available. It cannot know whether the hinted node is still leader.
2. A majority of two out of three voters is required to commit a new command. Raft delivers committed commands to each replica in order. Evaluate CAS **during application**, since another command may have won since submission.
3. On the leader, check both the Raft future error and the state machine's result before replying. A successful commit can still produce a CAS conflict.
4. Initially, submit `Get` through the same replicated command path and return the result from that command. Reads consume log space and quorum time, but leave the application revision unchanged. This gives a simple baseline for [linearizable reads](https://raft.github.io/raft.pdf#page=13). Measure the cost before optimizing.

**Recovery rule.** In cluster mode the snapshot and committed Raft log determine application state. Start from a fresh state, restore the latest usable snapshot and let Raft apply the committed suffix. Never replay the standalone WAL in this mode. A Raft index and an application revision count different things.

A voter selects its local engine at startup. The map and [LSM replica](../internal/lsm/replica.go) apply the same command encoding and produce interchangeable snapshots. The LSM replica flushes committed writes to disposable tables. If local storage fails during a committed mutation, the process stops. Continuing past that command could diverge from the other voters. Restart the voter from its original Raft directory after correcting the storage fault.

Snapshots contain a format version, the global revision and each live key's bytes and revision. Capture a consistent, immutable view. Encode it in deterministic key order, verify integrity on restore and replace the whole previous state. [Raft can persist a snapshot concurrently with later updates](https://github.com/hashicorp/raft/blob/main/fsm.go), so a snapshot must never share mutable data with those updates.

## Data directory ownership

[Directory acquisition](../internal/datadir/lock.go) takes an exclusive lock. Standalone file operations use a Go `os.Root` tied to that directory. The Raft stores accept paths, so they use the locked directory descriptor through Linux `/proc/self/fd`. If a directory moves, the running engine continues to use it even if another database takes over its former path.

First startup writes and syncs `MODE.init` with the engine identity and, for a cluster, the peer configuration. After creating the storage files, the engine syncs the directory, renames the marker to `MODE` and syncs the directory again. It can resume an interrupted initialization with a matching pending marker. Once `MODE` exists, startup refuses to recreate missing engine files. This check cannot detect the loss of the entire directory or a rollback to an internally consistent older copy.

## Client guarantees

Target **linearizability** for the four data operations. Clients should be able to explain each completed operation as taking effect at a single instant between its call and return. If a successful write finishes before a read begins, that read must observe it or a later change. Overlapping operations may take either legal order.

| Client observation | What the client can infer |
| --- | --- |
| Success | The mutation was applied after the relevant durability step. |
| CAS conflict | The supplied revision did not match when evaluated. The client may reread and reconsider. |
| Invalid request or explicit rejection before submission | No command was proposed. Correct the request or try the hinted leader. |
| Timeout, lost response or lost leadership after submission | The outcome is unknown. The command may still commit. Surface this to the caller. |

Use bounded deadlines. Retry reads and explicit pre-submission redirects within the deadline. Disable automatic mutation replay on ambiguous errors. Reissuing an old `Put` could overwrite a newer value. The [Raft Apply contract](https://pkg.go.dev/github.com/hashicorp/raft#Raft.Apply) also distinguishes a lost leader from a definite rejection.

## Scope and failure model

Run on one developer machine with loopback listeners or an isolated Compose network. Exercise process crashes, restarts, delayed messages and partitions. Assume functioning disks that honor sync. Local process tests cannot establish resilience to power loss, permanent disk loss or failures across regions.

The first release covers a single replicated group and point operations. Defer sharding, multi-key transactions, custom consensus, live membership changes, exactly-once retries and public deployment. A dashboard can follow once the CLI and metrics tell a consistent story.

## Package boundaries

| Location | Responsibility |
| --- | --- |
| `internal/kv` | Command types, validation, revision rules and memory state |
| `internal/wal`, `internal/standalone` | Record format, replay and serialized durable operations |
| `api/strata/v1`, `internal/server` | Protobuf definitions, generated bindings and gRPC handlers |
| `client`, `cmd/strata`, `cmd/stratad` | Go client, CLI and server startup |
| `internal/cluster` | Raft adapter, snapshots, bootstrap and status |
| `test/cluster`, `cmd/stratabench` | Process control, history checks, failure injection and workload generation |
| `internal/lsm` | Shared LSM tree, table codec, compaction, standalone manifest and disposable Raft tables |
