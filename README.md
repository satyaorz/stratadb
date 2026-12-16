# StrataDB

**A replicated key-value database in Go for small, frequently updated configuration records.** The standalone server and CLI are ready to try locally.

Imagine two release bots both read `deploy/api = v41`. One wants to deploy `v42` and the other wants to roll back to `v40`. Both think they are updating the same version. Then the database leader crashes. Which update won, and how can a replacement leader tell?

StrataDB will let a client say “change this value only if the revision I read is still current.” A three-node cluster will preserve that decision across a leader failure. The main deliverable is a repeatable experiment that tests both promises.

## Quickstart

On Linux, use Go 1.26 or later, Make and Python 3. Generated Protobuf bindings are checked in. Run these commands inside the repository.

```sh
make check         # formatting, module checks, vet and race tests
make demo-single   # two CLI writers and a restart, using disposable storage
make build
bin/stratad -data data -addr 127.0.0.1:7400
```

In a second terminal, run `bin/strata set deploy/api v41` then `bin/strata get deploy/api`. Stop the server with Ctrl+C. To regenerate RPC bindings, install protoc and run `make generate` with the pinned Go plugins.

Use a dedicated local directory. The standalone WAL grows with every mutation attempt, including failed conditional writes. Keep experiments small. RPCs are plaintext and unauthenticated. Use only trusted local addresses.

## The two-minute demo

1. Start three local processes with separate data directories. Show the leader, term and replication progress.
2. Start two clients with the same expected revision. Observe one successful update and one conflict. Either client can win.
3. Keep writing unique keys in the background. Kill the leader after a confirmed write. Show the interruption, the new leader and the first subsequent success.
4. Read the winning deployment and check every acknowledged background write. Report requests with unknown outcomes separately.
5. Restart the old leader, wait for it to catch up and compare the three replicas at the same point in the log.

CLI example with bin/ on PATH, starting with an empty database and showing one possible ordering of concurrent requests.

```console
$ strata set deploy/api v41
revision=1
$ strata get deploy/api
value=v41 revision=1
$ strata cas deploy/api --if-revision 1 --value v42
applied=true revision=2
$ strata cas deploy/api --if-revision 1 --value v40
applied=false current_revision=2
$ strata cluster status
```

## Build order

| Milestone | What you can show when it works | Estimated hours |
| --- | --- | ---: |
| [M1 · Memory](PLAN.md#m1) | Two competing writers, one winner | 6–10 |
| [M2 · Recovery](PLAN.md#m2) | Kill and restart a single process without losing confirmed writes | 12–18 |
| [M3 · Client and server](PLAN.md#m3) | A Go client and CLI talking to a durable gRPC server | 8–12 |
| [M4 · Replication](PLAN.md#m4) | Three processes agree on writes and elect a replacement leader | 16–24 |
| [M5 · Snapshots](PLAN.md#m5) | An offline replica catches up after old log entries expire | 12–18 |
| [M6 · Failure testing](PLAN.md#m6) | A repeatable failover demo and checked operation histories | 16–24 |
| [M7 · Performance](PLAN.md#m7) | A reproducible benchmark report with latency and recovery data | 10–14 |

Budget **80–120 focused hours** for the first portfolio release, roughly 8–12 weeks at 10 hours per week. This estimate includes time to study the implementation. Re-estimate after M2 using your actual pace. The [storage engine extension](PLAN.md#storage-engine-extension) has its own budget.

The first usable release is a **standalone database after M3**. The **portfolio release after M7** includes the cluster, tests, demo and performance report. Keep the workload small enough to fit in memory until the storage extension.

## How to start

Read the [operation rules](docs/design.md#operations) and try the [first exercise](PLAN.md#m1). Keep each AI-assisted change small enough to trace from a test through the implementation and back. The [design notes](docs/design.md) explain what StrataDB owns, what Raft provides and which failures the tests cover.

## Run three nodes

`make smoke-cluster` starts three compiled servers on temporary loopback ports, writes through each seed, kills the leader and checks the remaining single voter after another failure. It cleans up its own processes and temporary data.

For a persistent, isolated lab, use Docker Compose. Client and peer ports stay inside the Compose network.

```sh
make compose
docker compose exec a /strata -addr a:7400,b:7400,c:7400 cluster status
docker compose exec b /strata -addr b:7400 set deploy/api v41
docker compose exec c /strata -addr c:7400 get deploy/api
docker compose down
```

Keep all three named volumes across restarts. Only node a bootstraps on an empty directory. Losing its volume while other replicas still have state requires operator recovery. Live reconfiguration is outside this lab's scope.
