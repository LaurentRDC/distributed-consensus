# raft-consensus-wal

Adapter to the `raft-consensus` library, specifically for persistence using write-ahead logs via the `wal` package.

## Correctness

`raft-consensus-wal` is tested for correctness and durability using [Jepsen](https://github.com/jepsen-io/jepsen) and [LazyFS](https://github.com/dsrhaslab/lazyfs), so that you can trust that your data handled correctly. 

## Performance

The underlying write-ahead log implementation, `wal`, is designed to be high-performance. To check this, benchmarks are run against `sqlite`, where `wal` is at least as fast for the same durability guarantees.
