# Trace one update through StrataDB

[Quickstart](../README.md) · [Operation contract](design.md#operations)

Start with the two-writer problem. The database holds `deploy/api=v41` at revision 1. Alice and Bob both request a change based on revision 1. Alice wants v42 and Bob wants v40. Either writer may arrive first.

## 1. Find the moment the winner is chosen

Read [Store.Apply](../internal/kv/store.go). It compares the current revision with the expected one inside the same lock used to replace the value. Say Alice acquires the lock first. She observes 1, updates the database counter to 2, stores v42 and releases the lock. Bob then sees 2. His command returns that revision and leaves the counter alone.

Two separate calls to Get and Put would let both writers finish reading before either changed the key. The program could be free of data races and still lose an update. That is why the test checks the number of winners as well as using the race detector.

```sh
go test -race -count=20 -run TestSingleWinner ./internal/kv
go test -v -run 'TestOwnership|TestRevisions' ./internal/kv
```

An overwrite installs a private copy of the incoming byte slice. Readers can finish copying an older value after the read lock is released because writers never mutate those old bytes. Try removing a clone on a scratch branch. Predict which ownership assertion will catch it.

## 2. Follow the standalone path

Read the [CLI](../cmd/strata/main.go), [client](../client/client.go), [server](../internal/server/server.go) and [local database](../internal/standalone/db.go) in that order. A request becomes a command. The default standalone writer serializes the command, syncs the file and applies the command. Conditional commands are replayed in that same order.

One frame on disk contains the following fields. Integer fields use big-endian byte order.

| Bytes | Field |
| --- | --- |
| 0–3 | Magic and version, STW1 |
| 4–7 | Command length |
| 8–11 | CRC32 of bytes 0–7 |
| 12 onward | Command version, operation, key length, expected revision, key and value |
| Last 4 | CRC32 of the command |

The [decoder](../internal/wal/wal.go) checks the header before allocating the command buffer. A torn final record is truncated. A complete record with a bad checksum stops startup. A process killed between sync and reply can leave a committed change that the client never saw.

```sh
go test -v -run 'TestCrash|TestTornTail|TestFailClosed' ./internal/standalone
go test ./internal/wal -fuzz FuzzFrame -fuzztime 5s
```

## 3. Follow the same command through a cluster

Read [Node.Execute](../internal/cluster/cluster.go) and [machine.Apply](../internal/cluster/fsm.go). In this mode Raft orders commands before applying them. Both Alice's and Bob's commands can be committed to the Raft log. Only Alice's command changes application state in our example. Both commands advance the log, while only one advances the database revision.

A client that loses the response cannot conclude the write failed. The [failure tests](../test/cluster/faults_test.go) deliberately replace a successful reply with an error and check that an automatic retry did not create another revision.

```sh
go test -race -v ./test/cluster -run TestPartitionAndReplyLoss
go test -race -v ./test/cluster -run TestSnapshotCatchup
```

## 4. Check the evidence

After `make demo`, inspect the JSONL timeline under `artifacts/`. Find the kill event, then find the first successful write whose call began after that event. Subtract the kill timestamp from the return timestamp and divide by one million to recover milliseconds. Count confirmed writes, unavailable calls and unanswered mutations separately.

The [history checker](../test/cluster/history_test.go) considers possible legal orderings of overlapping operations. It gets a deliberately stale read in one test. A checker that accepted that history would be useless even if every real run passed.


## 5. Follow a deletion onto disk

Run `make demo-lsm`. Predict what a lookup will return after a deletion, after a full merge and after restart. Follow [the LSM walkthrough](lsm.md) to see when the engine can safely discard the deletion marker and how the manifest selects the correct WAL.

## 6. Switch engines during recovery

Run `go test -race -v ./test/cluster -run TestSwitchEngine`. One follower switches to LSM, receives more writes, snapshots its state and restarts with the map engine. Follow [the snapshot codec](../internal/kv/snapshot.go) and [the replica restore path](../internal/lsm/replica.go). The final CAS still expects the key's original revision, even though the cluster has processed other writes in between.

Try explaining why loading a standalone WAL alongside Raft recovery could apply an increment twice. Then trace how `Replica.Capture` keeps later compaction from changing an in-flight snapshot.
