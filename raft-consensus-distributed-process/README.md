# raft-consensus-distributed-process

Adapter to the `raft-consensus` library, specifically for use in Cloud Haskell (also known as `distributed-process`).

## Correctness

`raft-consensus-distributed-process` is tested for correctness using [Jepsen](https://github.com/jepsen-io/jepsen) and [LazyFS](https://github.com/dsrhaslab/lazyfs), so that you can trust that your data handled correctly. 
