# Measurements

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
