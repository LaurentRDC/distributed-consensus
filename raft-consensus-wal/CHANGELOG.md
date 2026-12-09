# Revision history for raft-consensus-wal

## 0.2.0.0

* Support for `raft-consensus-0.3`
* Fixed a decoding issue whereby a crash could lead the commit index and term unreadable, causing a crash-loop.

## 0.1.1.0

* Support for `raft-consensus-0.2`.
* Exported the `RaftRecord` type and constructors, which are
  required to implement serialization via something else
  than `binary`.

## 0.1.0.0

* First version. Released on an unsuspecting world.
