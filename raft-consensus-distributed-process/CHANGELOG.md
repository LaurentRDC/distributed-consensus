# Revision history for raft-consensus-distributed-process

## 0.1.2.0 -- Unreleased

* Support for `raft-consensus-0.2.0.0`

## 0.1.1.0 -- 2026-11-30

* Snapshots are now automatically chunked, preventing a large snapshot from being truncated in transit,
  and allowing other messages to be interleaved on certain types of connections (#19).

## 0.1.0.0 -- 2026-11-26

* First version. Released on an unsuspecting world.
