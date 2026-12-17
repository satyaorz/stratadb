# StrataDB

[![Go checks](https://github.com/satyaorz/stratadb/actions/workflows/ci.yml/badge.svg)](https://github.com/satyaorz/stratadb/actions/workflows/ci.yml)

A small replicated key-value database in Go. Two deployment clients can race to update a version, one can win, and the cluster can preserve that decision through a leader crash.

[Code walkthrough](docs/walkthrough.md) · [Design](docs/design.md) · [Measurements](docs/benchmarks.md) · [Project checklist](PLAN.md)

## Check a failover in seconds

Run the saved experiments through an independent verifier with Python 3.8+ and no servers or dependencies.

```sh
python3 scripts/verify.py docs/results/failover-*.jsonl
```

The verifier checks the winning update, every confirmed readback and the time to the first successful write issued after the leader died. It reconstructs the expected snapshot and compares its SHA-256 digest with each replica’s recorded digest. This checks consistency within each saved trace. Run the live demo below to collect fresh evidence.

## Try it locally

Use Linux, Go 1.26 or later, Make and Python 3. The demos start their own processes on loopback, use fresh temporary data directories and clean up after themselves. Generated Go bindings are included.

```sh
make demo-single   # race two writers, restart, read the winner
make demo          # kill the leader during writes and verify recovery
make check         # formatting, module checks, Go vet and race tests
```

## The two-minute demo

Run `SEED=17 make demo` to reproduce a workload. Election timing and which client wins can vary.

1. Three servers elect a leader. Two clients use the same starting deployment revision and compete to replace it.
2. The controller checks that exactly one update succeeded. It starts writing unique keys and kills the leader during the stream.
3. It times the next successful write issued after the kill, then reads the winning deployment and every acknowledged key. A lost reply is reported separately because its write may have committed.
4. The old leader restarts. After a final marker, the controller compares SHA-256 digests of the three replicas' state, including revisions.

See the [recorded run](docs/results/failover.cast) with `asciinema play docs/results/failover.cast` or inspect its [request timeline](docs/results/failover-41.jsonl). The demo writes its timeline under `artifacts/`. Only the lab build supports the local signal used to export digests. The regular server exposes five RPCs.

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

## How commands run

```text
       CLI or Go client
              |
         gRPC service
           /       \
   standalone     three voters
        |               |
  append and sync    leader proposes to Raft
  local command      majority commits
        |               |
        +-------+-------+
                |
       apply in order to
       revisioned Go map
```

The two modes share a state machine and command encoding. Standalone mode owns a checksummed write-ahead log. Cluster mode uses [HashiCorp Raft](https://github.com/hashicorp/raft) for consensus and [raft-boltdb](https://github.com/hashicorp/raft-boltdb) for persistent Raft state. Even reads go through the replicated log. This keeps the consistency model simple and increases read latency and log traffic.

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

Keep all three named volumes across restarts. Only node a bootstraps an empty cluster. Losing its volume while other replicas still have state requires operator recovery. The fixed group can continue after one node fails. A sole remaining node cannot commit new commands.

## Verification

| Command | What it checks |
| --- | --- |
| `make verify-traces` | Recompute the three saved failover results offline |
| `make smoke-cluster` | Requests through every seed, replacement leader and quorum loss |
| `make test-faults` | Repeated partition, missed snapshot, response loss, history and process tests |
| `make bench` | Short workload matrix on temporary storage |
| `make bench-disk` | Small, synced workload on the project filesystem |
| `make generate` | Regenerate RPC bindings using protoc and pinned Go plugins |

## Scope

Local development on trusted networks only. The service has no authentication or encryption. Use a dedicated directory per node. The keyspace and snapshot encoding must fit in memory. The standalone WAL grows until the directory is retired. The replicated log can be compacted after snapshots. Tests cover process crashes and simulated partitions on one host. Hardware failure, disk loss and cross-region operation are outside these experiments.
