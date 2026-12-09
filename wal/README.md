# wal

Implementation of write-ahead logs in Haskell.

Write-ahead logs are append-only durable logs, which are often used for persistence of data in databases or other
fault-tolerant distributed systems.

The implementation in this package features multi-threaded writers, batching, and simultaneous readers, for maximum
throughput.

## Correctness

Beyond unit tests, `wal` is tested for correctness and durability using [Jepsen](https://github.com/jepsen-io/jepsen) and [LazyFS](https://github.com/dsrhaslab/lazyfs), so that you can trust that your data handled correctly. 

## Performance

`wal` is intended to be high-performance. To check this, benchmarks are run against `sqlite`, where `wal` is at least as fast for the same durability guarantees. However, contrary to `sqlite`, `wal`'s throughput increases linearly with the number of writers.

You can run benchmarks with

```console
cabal bench wal
```
