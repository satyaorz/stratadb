# Full disk measurements

108 trials on `btrfs` at commit `3e16df08a2f752d3cd736b53af25f60b8289beff`.
4,477,675 operations completed successfully during measurement.

| Phase | Errors | Of which unknown |
| --- | ---: | ---: |
| Warm-up | 121 | 81 |
| Measurement | 935 | 787 |

The observed leader term changed in 0 trials. At least one snapshot index changed in 54 trials. Observations bracket warm-up and measurement.

Each row summarizes three seeds. Throughput and latency columns show the median of the three per-trial results. Error counts are sums. A dash indicates that at least one trial had no samples for that operation.

| Engine | Nodes | Clients | Reads | Ops/s | Get p95 (ms) | Put p95 (ms) | Errors | Unknown |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| memory | 1 | 1 | 95% | 1,351.7 | 0.944 | 17.665 | 2 | 1 |
| lsm | 1 | 1 | 95% | 1,458.8 | 1.377 | 15.925 | 0 | 0 |
| memory | 3 | 1 | 95% | 54.3 | 57.217 | 65.334 | 1 | 0 |
| lsm | 3 | 1 | 95% | 50.0 | 85.888 | 88.610 | 0 | 0 |
| memory | 1 | 1 | 50% | 375.5 | 0.577 | 16.107 | 1 | 1 |
| lsm | 1 | 1 | 50% | 550.1 | 0.709 | 13.326 | 0 | 0 |
| memory | 3 | 1 | 50% | 36.8 | 77.499 | 78.203 | 0 | 0 |
| lsm | 3 | 1 | 50% | 42.0 | 53.404 | 53.807 | 1 | 0 |
| memory | 1 | 1 | 0% | 221.5 | — | 14.589 | 2 | 2 |
| lsm | 1 | 1 | 0% | 208.1 | — | 15.607 | 1 | 1 |
| memory | 3 | 1 | 0% | 27.0 | — | 79.847 | 1 | 1 |
| lsm | 3 | 1 | 0% | 32.0 | — | 66.151 | 1 | 1 |
| memory | 1 | 8 | 95% | 4,202.6 | 8.856 | 17.819 | 0 | 0 |
| lsm | 1 | 8 | 95% | 3,652.8 | 10.185 | 27.132 | 0 | 0 |
| memory | 3 | 8 | 95% | 128.0 | 202.756 | 221.688 | 0 | 0 |
| lsm | 3 | 8 | 95% | 95.5 | 249.415 | 283.673 | 8 | 0 |
| memory | 1 | 8 | 50% | 393.2 | 16.623 | 110.285 | 16 | 12 |
| lsm | 1 | 8 | 50% | 384.9 | 16.956 | 112.817 | 8 | 7 |
| memory | 3 | 8 | 50% | 108.0 | 176.916 | 241.899 | 40 | 20 |
| lsm | 3 | 8 | 50% | 115.2 | 225.075 | 216.753 | 3 | 3 |
| memory | 1 | 8 | 0% | 216.6 | — | 106.305 | 16 | 16 |
| lsm | 1 | 8 | 0% | 203.2 | — | 106.569 | 8 | 8 |
| memory | 3 | 8 | 0% | 100.0 | — | 275.352 | 23 | 23 |
| lsm | 3 | 8 | 0% | 136.6 | — | 196.955 | 6 | 6 |
| memory | 1 | 32 | 95% | 4,147.9 | 15.348 | 188.388 | 0 | 0 |
| lsm | 1 | 32 | 95% | 4,455.2 | 15.884 | 202.692 | 32 | 18 |
| memory | 3 | 32 | 95% | 499.3 | 230.689 | 237.919 | 1 | 1 |
| lsm | 3 | 32 | 95% | 368.3 | 251.859 | 251.667 | 33 | 1 |
| memory | 1 | 32 | 50% | 440.2 | 15.105 | 410.846 | 0 | 0 |
| lsm | 1 | 32 | 50% | 421.8 | 16.540 | 442.683 | 32 | 32 |
| memory | 3 | 32 | 50% | 424.9 | 238.942 | 237.933 | 41 | 41 |
| lsm | 3 | 32 | 50% | 450.0 | 230.447 | 229.392 | 160 | 94 |
| memory | 1 | 32 | 0% | 218.9 | — | 546.301 | 32 | 32 |
| lsm | 1 | 32 | 0% | 207.6 | — | 457.382 | 32 | 32 |
| memory | 3 | 32 | 0% | 386.6 | — | 238.790 | 193 | 193 |
| lsm | 3 | 32 | 0% | 400.1 | — | 258.742 | 241 | 241 |
