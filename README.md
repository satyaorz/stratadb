# StrataDB

[![Go checks](https://github.com/satyaorz/stratadb/actions/workflows/ci.yml/badge.svg)](https://github.com/satyaorz/stratadb/actions/workflows/ci.yml)

StrataDB is a Go key-value database with revision-based compare-and-swap, a gRPC API and a three-voter Raft mode. Each server can keep values in a map or flush them to sorted tables with an LSM tree. Run a local cluster, kill its leader during writes and check which revisions survived.

[Code walkthrough](docs/walkthrough.md) · [Design](docs/design.md) · [Measurements](docs/benchmarks.md) · [Project checklist](PLAN.md)

## Measured on one host

[108 disk trials](docs/benchmarks.md#full-disk-matrix) compared four configurations across client counts and read/write mixes. The driver recorded 4,477,675 successful operations and 935 errors during measurement, including 787 writes with unknown outcomes. [Inspect the results by workload](docs/results/full.md) or run `make verify-matrix` to check the published table offline.

## Check a failover in seconds

Run the saved experiments through an independent verifier with Python 3.8+ and no servers or dependencies.

```sh
python3 scripts/verify.py docs/results/failover-*.jsonl
```

The verifier checks the winning update, every confirmed readback and the time to the first successful write issued after the leader died. It reconstructs the expected snapshot and compares its SHA-256 digest with each replica’s recorded digest. This checks consistency within each saved trace. Run the live demo below to collect fresh evidence.

## Try it locally

Use Linux, Go 1.26 or later, Make and Python 3. Cluster mode needs `/proc/self/fd` to keep Raft storage tied to its locked directory. The demos start their own processes on loopback, use fresh temporary data directories and clean up after themselves. Generated Go bindings are included.

```sh
make demo-single   # race two writers, restart, read the winner
make demo-lsm      # compact sorted tables and recover the next update from the WAL
make demo          # kill the leader during writes and verify recovery
make demo-raft-lsm # repeat with LSM tables on all three voters
make check         # formatting, module checks, Go vet and race tests
```

## The two-minute demo

Run `SEED=17 make demo` to reproduce a workload. Election timing and which client wins can vary.

1. Three servers elect a leader. Two clients use the same starting deployment revision and compete to replace it.
2. The controller checks that exactly one update succeeded. It starts writing unique keys and kills the leader during the stream.
3. It times the next successful write issued after the kill, then reads the winning deployment and every acknowledged key. A lost reply is reported separately because its write may have committed.
4. The old leader restarts. After a final marker, the controller compares SHA-256 digests of the three replicas' state, including revisions.

See the [recorded run](docs/results/failover.cast) with `asciinema play docs/results/failover.cast` or inspect its [request timeline](docs/results/failover-41.jsonl). The demo writes its timeline under `artifacts/` and runs the same offline verifier on it. Only the lab build supports the local signal used to export digests. The regular server exposes five RPCs.

## Use the CLI

```sh
make build
bin/stratad -data data -addr 127.0.0.1:7400
```

In another terminal, start with a fresh store.

```console
$ bin/strata set deploy/api v41
revision=1
$ bin/strata get deploy/api
value=v41 revision=1
$ bin/strata cas deploy/api --if-revision 1 --value v42
applied=true revision=2
$ bin/strata cas deploy/api --if-revision 1 --value v40
applied=false current_revision=2
$ bin/strata del deploy/api
deleted=true revision=3
```

A missing read exits with code 2 and a CAS conflict exits with 3. Other errors exit with 1. Use `-timeout 5s` before a command to set its deadline. Stop the server with Ctrl+C and reuse the same directory to recover. Never retry an uncertain mutation blindly.

## Choose a storage engine

The default standalone server keeps live values in a map and syncs writes to a local log. To use the **log-structured merge tree (LSM)**, start a server in its own directory.

```sh
bin/stratad -engine lsm -data data-lsm -flush-bytes 4194304
```

The same CLI and Go client work with both engines. Keep the same engine when reopening a **standalone** directory. A **Raft voter** can switch engines on restart because both use the same Raft log and snapshot format.

| Deployment | What survives restart | Try it |
| --- | --- | --- |
| Standalone map | Synced command log | `make demo-single` |
| Standalone LSM | Manifest, sorted tables and active log | `make demo-lsm` |
| Raft with maps | Replicated log and snapshots | `make demo` |
| Raft with LSM | Replicated log and snapshots, with local tables rebuilt during recovery | `make demo-raft-lsm` |

See the [storage walkthrough](docs/lsm.md) for the file format, crash tests and Bloom filter experiment.

On restart, a directory with a `MODE` marker must still contain the engine’s files. If startup reports a missing WAL, manifest or Raft database, preserve the directory and check the data path and volume mount before restoring from a known good copy. An entirely empty directory looks like a first start.

## How commands run

```text
                          CLI or Go client
                                 |
                            gRPC service
                  /                              \
             standalone                     three voters
         local synced WAL                 Raft majority commit
           /          \                      /        \
     memory map     LSM tree            memory map    LSM tree
```

All four configurations share revision and compare-and-swap rules. Cluster mode uses [HashiCorp Raft](https://github.com/hashicorp/raft) for consensus and [raft-boltdb](https://github.com/hashicorp/raft-boltdb) for persistent Raft state. Cluster reads go through the replicated log. This keeps the consistency model simple and increases read latency and log traffic.

StrataDB implements the revision and CAS semantics, WAL format, snapshot codec, Raft adapter, client, CLI, test controller and benchmark driver. [Porcupine](https://github.com/anishathalye/porcupine) checks complete concurrent histories against an independent specification.

## Run a persistent cluster

Docker Compose is optional. The three containers communicate inside a private Compose network. Run the CLI there so the addresses returned by leader discovery resolve.

```sh
make compose
docker compose exec a /strata -addr a:7400,b:7400,c:7400 cluster status
docker compose exec b /strata -addr b:7400 set deploy/api v41
docker compose exec c /strata -addr c:7400 get deploy/api
docker compose down
```

Use `STRATA_ENGINE=lsm make compose` to start all three voters with LSM tables. The default is `memory`. Keep all three named volumes across restarts. Only node a bootstraps an empty cluster. Losing its volume while other replicas still have state requires operator recovery. The fixed group can continue after one node fails. A sole remaining node cannot commit new commands.

## Verification

| Command | What it checks |
| --- | --- |
| `make verify-matrix` | Check 108 measured trials and regenerate the comparison in memory |
| `make verify-traces` | Recompute the saved failover results offline |
| `make smoke-cluster` | Requests through every seed, replacement leader and quorum loss |
| `make test-faults` | Repeated partition, missed snapshot, response loss, history and process tests |
| `make bench` | Short workload matrix on temporary storage |
| `make bench-disk` | Small, synced workload on the project filesystem |
| `make bench-preview` | Short disk trials using the full 10,000-key preload in all four configurations |
| `make bench-engines` | 108 sequential, one-minute disk trials plus warm-up and startup |
| `make generate` | Regenerate RPC bindings using protoc and pinned Go plugins |

## Scope

Local development on trusted networks only. The service has no authentication or encryption. Use a dedicated directory per node. The default standalone engine keeps the keyspace in memory and its WAL grows with writes. Standalone LSM rotates its WAL. Both LSM modes pause during compaction. Raft snapshots still require memory proportional to the live keyspace, including on LSM voters. Tests cover process crashes and simulated partitions on one host. Hardware failure, disk loss and cross-region operation are outside these experiments.
