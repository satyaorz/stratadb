# Inside the LSM engine

Start with `make demo-lsm`. The demo uses a one-byte threshold so each successful change flushes immediately. Normal use defaults to 4 MiB of encoded WAL bytes per flush. Use a dedicated directory and the same `-engine lsm` flag on restart.

## Follow one deletion

The deployment key illustrates why a delete needs its own record. Each row below is a successful change. The competing client loses its compare-and-swap and consumes no revision.

| Revision | Operation | What a later read sees |
| ---: | --- | --- |
| 1 | Put the initial deployment | Table 1 contains v41. |
| 2 | One of two clients replaces v41 | Table 2 hides the old value. |
| 3 | Delete the deployment | Table 3 contains a deletion marker, also called a tombstone. The read stops here. |
| 4 | Set the region to west | Four sorted tables are live. |
| 5 | Set the environment to testing | A full merge keeps the region and environment. It discards the deployment and its tombstone together. |
| 6 | After a restart, change region from revision 4 to east | The default flush threshold leaves this update in the new WAL. Another restart recovers it. |

## Read and write paths

[DB.Execute](../internal/lsm/db.go) holds one writer lock from the revision check through publication. A successful mutation appends a checksummed command to the write-ahead log, syncs the file and updates a map called the memtable. Repeated overwrites also count toward the flush threshold. A single command may overshoot it. The threshold controls log payload, and heap usage also includes Go objects, indexes and filters.

A lookup checks the memtable, then the immutable tables from newest to oldest. A Bloom filter can rule out a key. If it cannot, a binary search finds the block whose first key is the greatest one at or below the target. The reader checks the block against the CRC32 saved in the index at open time and scans its records. A tombstone stops the search even if another file still stores the old bytes.

The [table format](../internal/lsm/table.go) starts with `SST1`. Each block contains a big-endian payload length, CRC32 and sorted records. Blocks target 32 KiB. A larger record occupies its own block. Each record contains a 16-bit key length, 32-bit value length, 64-bit revision, key bytes and value bytes. The maximum unsigned 32-bit length marks a deletion. A length of zero represents a live empty value.

The engine scans live tables at startup to validate them and rebuild the sparse index and Bloom filter. This trades startup time for a simple file format. Each table retains one index entry per block and approximately ten filter bits per key.

## Standalone crash recovery

The [manifest](../internal/lsm/manifest.go) identifies the live tables, their byte sizes, record counts and SHA-256 digests, the revision covered by those tables, and exactly one WAL generation. Even a fully deleted database retains its revision counter.

The per-table digest catches a substituted file even when its length, record count and individual block checksums are valid. Older v1 manifests omit the digest. On the first open, those tables have only the original format and block checks. The next successful flush records digests for all live tables.

1. Stream sorted rows into a new table, sync it and reopen it for validation.
2. Create and sync an empty replacement WAL. Sync the directory so the new filenames are durable.
3. Write and sync a checksummed temporary manifest. Rename it over `MANIFEST` and sync the directory again.
4. Switch the active files, then retire old generations. Startup cleans up interrupted publication only after validating the selected state.

Before the switch, the old WAL contains the batch. After the switch, the table contains it and the new WAL starts empty. A failed publication stops the engine until recovery. The controller tests abrupt process exits at eight boundaries for both incremental flush and compaction. This does not simulate hardware failure or a device ignoring sync.

## LSM on a Raft voter

Run `make demo-raft-lsm`. Each voter uses a one-byte threshold to force table creation during the short demo. Normal operation uses 4 MiB. In cluster mode the byte counter includes the encoded successful mutations. In standalone mode it also includes the WAL frame headers and checksums.

[Replica.Apply](../internal/lsm/replica.go) receives commands that Raft has already committed. It uses the same lookup, revision, merge and table code as the standalone tree. For each flush the replica opens a temporary file under its locked data directory, immediately unlinks it and keeps its descriptor. The operating system reclaims the table on close or process exit. There is no second recovery log to reconcile.

For example, a voter might stop after applying Raft index 400 with its last snapshot at index 300. On restart it restores that snapshot, then applies the committed suffix in order. It reconstructs every key's revision and the global revision even when a snapshot contains no live keys. Raft indexes can advance on reads and failed compare-and-swap requests, which leave the global revision unchanged.

Capturing a snapshot merges all inputs and copies live values while holding the engine lock. The resulting view can be encoded concurrently with compaction. Restore checks the snapshot and prepares a replacement table before switching views. This costs memory proportional to live data at snapshot time. A local I/O failure during a committed mutation stops the voter so it cannot continue with a divergent state.

```sh
go test -race ./test/cluster -run 'TestSwitchEngine|TestSnapshotCatchup|TestConcurrentHistory'
go test -race ./internal/lsm -run TestReplica
```

## Costs and experiments

The fifth flush performs a [streaming merge](../internal/lsm/merge.go) across four tables and the memtable. It keeps one block per disk input and chooses the highest revision for each key. Since the merge covers all old files, it can omit tombstones. The tradeoff is write amplification and a pause for concurrent requests while the writer holds the lock. Large datasets also need space for both old and new files during publication.

```sh
go test -race ./internal/lsm -run 'TestMatchesMap|TestCASDuringFlush|TestMergeAcrossBlockBoundaries'
go test -v ./internal/lsm -run TestCrashPublication
go test ./internal/lsm -run TestIndexAndFilter -v -bench BenchmarkMissingKey -benchmem
```

See the [measured Bloom filter results](benchmarks.md#lsm-missing-key-lookups).
