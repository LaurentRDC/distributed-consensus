# raft-consensus-grapesy

Adapter to the [`raft-consensus`](https://hackage.haskell.org/package/raft-consensus) library, providing networking over gRPC via [`grapesy`](https://hackage.haskell.org/package/grapesy).

It provides:

* `Network.GRPC.Raft`: networking for the nodes of a cluster;
* `Network.GRPC.Raft.Client`: sessions for clients of a cluster;
* `Network.GRPC.Raft.Admin`: sessions for administering a cluster, e.g. changing its membership.

The module documentation explains how to use each of them, with examples.

This package does not define the Protobuf schema. You write the `.proto` file for your entries, results and state, and provide a `Protobuf` instance for each message type that crosses the network. The documentation of the `Protobuf` class explains how.

See examples in the [main repository](https://github.com/LaurentRDC/distributed-consensus) for some end-to-end implementations of gRPC-based clusters

## Performance

The performance of this library, along with `raft-consensus`, is benchmarks against Etcd, a mature key-value store
that also is based on the Raft consensus algorithm. Using `raft-consensus-grapesy` gives you at least as much throughput as Etcd for the exact same workload. Nice!

## Correctness

The underlying `raft-consensus` library is tested with deterministic simulation and with [Jepsen](https://github.com/jepsen-io/jepsen). See the [main repository](https://github.com/LaurentRDC/distributed-consensus) for details.
