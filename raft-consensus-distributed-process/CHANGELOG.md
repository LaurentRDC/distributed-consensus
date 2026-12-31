# Revision history for raft-consensus-distributed-process

## 0.4.0.0

* Support for `raft-consensus-0.4.0.0`, including support for client monitors;
* Clients now monitor counterparties, such that e.g. leader crashes are noticed and handled automatically.

## 0.3.1.0

* Responses to a client are now sent in batches, for maximum throughput.
* The types of `Control.Distributed.Process.Raft.{Admin,Client}.{sessionId,lowestUnacknowledgedSequenceNum,setLeader}` have been specialized to `NodeId` and `Process`, rather than simply be re-exports of `raft-consensus`'s implementations.

## 0.3.0.0

* Support for `raft-consensus-0.3.0.0`. `withSession` now takes a non-empty list of cluster nodes to contact, rather than a single node.
* All functionality is now in the main library, rather than divided across public sublibraries. This makes it easier
  to manage documentation
* Support for scoped requests: use `withRequest` instead of `newRequest` and the admin command builders.

## 0.2.0.0

### Breaking changes

* Support for `raft-consensus-0.2.0.0`.
* Client and admin interfaces are now session-based: use `withSession` and `sendRequest`

## 0.1.1.0

* Snapshots are now automatically chunked, preventing a large snapshot from being truncated in transit,
  and allowing other messages to be interleaved on certain types of connections (#19).

## 0.1.0.0

* First version. Released on an unsuspecting world.
