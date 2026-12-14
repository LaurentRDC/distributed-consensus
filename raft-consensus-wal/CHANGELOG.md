# Revision history for raft-consensus-wal

## 0.3.0.0

* Fixed log entries being lost on restart when they were appended while a snapshot was being written. Snapshots are now stored in a `snapshot` file instead of in the write-ahead log, and log segments fully covered by a snapshot are deleted. Data directories written by earlier versions cannot be read back: their snapshots are not found.
To support this, `withPersistence` takes a second `WALCodec`, for snapshots. `RaftRecord` no longer has a `SnapshotRecord` constructor.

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
