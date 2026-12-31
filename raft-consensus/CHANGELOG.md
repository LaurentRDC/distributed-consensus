# Revision history for raft-consensus

## 0.4.0.0

### Breaking changes

* Added support for a pre-vote stage, in which a node cluster that *thinks* an election round should start first asks other cluster nodes if that's the case. This prevents a slow follower from triggering a real election round, even if the leader is healthy. This is a breaking change because the `RequestVote` RPC and `RequestVoteResult` RPC result now have an additional field (#38).
* Added support for client monitors. A client can register a monitor with the Raft cluster, such that the client is notified when a certain condition happens (#42, #45, #46). This is done via a new field in `Implementation` (`stateMonitor`), which is optional, but requires a type parameter (`monitor`) to be passed everywhere.
  This functionality can be disabled by setting `monitor :: Data.Void.Void` and `stateMonitor = Data.Void.absurd`.

## Bug fixes

* Fixed an issue where a very late, duplicate of an already-answered request could be applied a second time.

## 0.3.1.1

* Fixed a packaging issue that resulted in the wrong source distributed being distributed.

## 0.3.1.0

* Improved throughput by up to 30% under load by allocating specific threads to respond to clients and other cluster members (#34).
* Fixed an issue where a crashed node may be extremely slow to recover.
* Fixed an issue where a snapshot being applied could leave inconsistent log entries, leading to an incoherent log (#30).
* Fixed a potential issue where a stale snapshot (e.g. from a delayed RPC) could be applied.

## 0.3.0.0

The major improvement in this release is that client requests are now automatically idempotent, with no added configuration
needed.

To support this, breaking changes were needed, including the way requests are managed client-side, and what data
needs to be persisted by the cluster. See details below.

### Breaking changes

* Added a session registration system for clients and admins. This means that calling `withSession` will first communicate
  with the Raft cluster to register a session.
  In order to do this, a few types had to change, namely `ClientRequestId` / `AdminRequestId`, and `ClientImplementation` / `AdminImplementation`.
* `withSession` now takes a seed, non-empty list of cluster nodes to contact, rather than a single node. This seed list is only used for session registration.
* A session now automatically synchronizes with a Raft cluster regarding membership, including leader changes. This means that a session
* Requests are now scoped: requests are now created and used using `withRequest`, which safely manages the lifetime of requests to prevent correctness and performance issues.
  can recover from a state where the leader is unknown by many nodes in the cluster (#24).
* Removed `UnexpectedResponse` from the constructors of `SessionError`, since it should truly never happen in practice.

### Other changes

* Fixed an issue where server threads spawned from `Distributed.Process.Raft.runRaftServer` would not get cleaned up properly following a crash.
* Improved performance by forking few threads, including for each heartbeat, which increased throughput by between 20% and 40%.
* Improved performance by batching handling of `AppendEntries` RPC in followers, increasing throughput by 50% in certain high-pressure scenarios.
* Removed `UnexpectedResponse` from the constructors of `SessionError`, since it should truly never happen in practice.

## 0.2.0.0

### Breaking changes

* Uniform data modeling for all remote procedure-calls. In particular, vote requests and results now have
  their own record types (`RequestVote` and `RequestVoteResult`).
* Client and admin interfaces are now session-based: use `withSession` and `sendRequest`.
* Data constructors no longer have a `Mk` prefix.
* `SessionId` and the types needed to serialize requests and responses are now exported.

## 0.1.1.0

* Improved that latency of service read-only requests. In version 0.1.0.0, a read-only request
  could never be served faster than a heartbeat period. Starting with version 0.1.1.0, read-only
  requests trigger a heartbeat when appropriate, cutting latency by up to 40% (#13).
* Optimistically assume success when replicating to followers, which is almost always right,
  and reduces the amount of replicating done. This can lead to a 2x increased throughput
  in the extreme case of a very fast network (in which case replication is bottlednecked by persistence) (#16).
* Persisting log entries and replicating across the cluster is now performed in parallel, which can
  increase throughput by a factor of 2x under load (#15).

## 0.1.0.0

* First version. Released on an unsuspecting world.
