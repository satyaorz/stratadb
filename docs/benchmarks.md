# Measurements

## Single-node baseline before replication

Run `go test -bench=. -benchmem ./internal/server`. One sequential client, one key, 256-byte payload, Go 1.27.2 on Linux amd64, i5-12450H. The Go test temporary directory on this host was tmpfs. These numbers include loopback gRPC overhead and a Sync call for each mutation, without physical storage latency.

| Operation | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Get | 141217 | 11402 | 168 |
| Put | 139682 | 12165 | 170 |

One run only. Timing differences this small need repeated measurements.
