# Measurements

## Single-host workloads

These short runs used commit `983eb4f`, Go 1.27.2 on Linux amd64, an i5-12450H and about 23 GiB of RAM. All nodes and the load generator shared one machine. Host load varied. Each worker issued one request at a time through a shared gRPC client. Keys were uniform, values were 256 bytes, and the seed was 41. File sync remained enabled. Each case started with fresh data.

### Disk probe

Run `make bench-disk` for a 32-key, one-worker workload with 50% reads, one second of warm-up and five seconds of measurement. This machine used Btrfs. [Raw measurements](results/disk.jsonl) include server CPU, sampled resident memory, file growth and separate latency percentiles.

| Mode | Completed ops/s | Read p95 | Write p95 | Errors |
| --- | ---: | ---: | ---: | ---: |
| Standalone | 689 | 0.95 ms | 7.10 ms | 0 |
| Three local voters | 94 | 27.59 ms | 28.50 ms | 0 |

A standalone read only needs the synchronized map. A cluster read takes a round through the replicated log, including persistence. In this run its p95 was close to the write p95. The two modes share the same request format and data model.

The initial 10,000-key disk preload timed out. A separate file sync probe saw many calls around 60 ms. The reduced probe above completed. The planned full disk experiment remains open. `make bench-full` schedules 54 fresh cases with 10-second warm-ups and 60-second measurement windows, taking at least 63 minutes plus setup and preload time. Run it on an idle host with suitable disk capacity. Inspect errors and timeouts before interpreting the results.

### Temporary storage

Run `make bench` for the [18-case short matrix](results/quick.jsonl). Here the temporary filesystem was RAM-backed tmpfs. Each case preloaded 10,000 keys, warmed up for one second and measured two seconds. All cases completed with zero reported errors. These figures describe local process and network overhead under this workload. They cannot estimate durable disk throughput. The 50% read subset is below.

| Workers | Standalone ops/s | Three voters ops/s | Three voters read p95 | Three voters write p95 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 4,154 | 1,308 | 1.39 ms | 1.58 ms |
| 8 | 17,527 | 2,366 | 7.97 ms | 8.18 ms |
| 32 | 21,693 | 3,694 | 18.53 ms | 18.52 ms |

The JSONL rows include the aggregate server CPU time, peak observed sum of resident sizes sampled about every 50 ms, and growth of the log files. A preallocated Raft file can grow by zero bytes while accepting commands. Single short runs are noisy. Compare like workloads on the same storage.

## Leader failures

To audit the recorded outcomes, run `make verify-traces`. For an individual live run, pass the generated JSONL path to `python3 scripts/verify.py`. The script understands the demo’s fixed operation order and snapshot v1 format. A single missing revision and a single unknown write can identify a committed write whose reply was lost. If missing revisions have multiple possible explanations, verification stops with an error. The original client still counts the outcome as unknown.

Run `SEED=17 make demo` to repeat one workload. Each request starts a CLI process. Elapsed time starts immediately before killing the leader and ends when the controller receives the first successful reply to a write issued after the kill. This includes client startup and leader discovery. Calls use a 450 ms deadline during the stream. The controller uses a new key on each attempt and never repeats an uncertain mutation. The tests use temporary storage.

| Timeline | Recovery time | Confirmed keys verified | Unknown outcomes | Unavailable |
| --- | ---: | ---: | ---: | ---: |
| [Seed 17](results/failover-17.jsonl) | 2.716 s | 12 | 1 | 5 |
| [Seed 41](results/failover-41.jsonl) | 2.892 s | 11 | 0 | 6 |
| [Seed 92](results/failover-92.jsonl) | 2.137 s | 11 | 1 | 4 |

All three trials preserved the winning CAS and every acknowledged background write. The restarted replica matched the majority's state digest at the final marker in each trial. Unknown calls are excluded from the confirmed counts. The separate linearizability checker only considers complete histories.

## Single-node baseline before replication

Run `go test -bench=. -benchmem ./internal/server`. One sequential client, one key, 256-byte payload, Go 1.27.2 on Linux amd64, i5-12450H. The Go test temporary directory on this host was tmpfs. These numbers include loopback gRPC overhead and a Sync call for each mutation, without physical storage latency.

| Operation | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Get | 141217 | 11402 | 168 |
| Put | 139682 | 12165 | 170 |

One run only. Timing differences this small need repeated measurements.

## Reusing a WAL frame

An allocation profile from the [initial implementation](results/before.txt) attributed 18 MiB of approximately 594 MiB to the command encoder and WAL framing. The standalone writer holds one exclusive lock and can reuse its own buffer through the synchronous write. Cluster proposals still own their bytes separately.

Median loopback Put allocation fell from 12,096 to 11,490 B/op in [three more runs](results/after.txt). Median time rose from 156,171 to 160,199 ns/op. These short trials support a reduction in allocation volume. They do not establish a latency improvement.

```sh
go test ./internal/server -run='^$' -bench=BenchmarkLoopback -benchmem -count=3 -memprofile=heap.prof
go tool pprof -top -alloc_space heap.prof
```

## LSM missing-key lookups

[Raw runs](results/lsm-bloom.txt) on Linux amd64, Go 1.27.2 and an i5-12450H. The test built one table of 8,192 even-numbered keys with 256-byte values. It found every inserted key and checked 8,191 absent odd-numbered keys inside the table's range. This deliberately excludes cheap out-of-range misses.

| Bloom filter | Memory for filter | Block reads for 8,191 misses | Median time per miss over 3 runs |
| --- | ---: | ---: | ---: |
| Disabled | 0 | 8,191 | 10,876 ns |
| Enabled | 10,240 bytes | 53 | 235.8 ns |

The filter skipped 99.35% of logical block reads in this test. Its 53 false positives all returned the correct missing-key result after an exact lookup. The counter measures calls to the file's `ReadAt` method. This is a local table microbenchmark on temporary memory-backed storage. The numbers exclude RPC costs, successful reads, disk latency and compaction.

```sh
go test ./internal/lsm -run TestIndexAndFilter -v -bench BenchmarkMissingKey -benchtime=400ms -count=3 -benchmem
```
