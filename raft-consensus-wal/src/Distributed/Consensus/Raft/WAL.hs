{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- I like <&>
{- HLINT ignore "Functor law" -}
module Distributed.Consensus.Raft.WAL
  ( withPersistence,

    -- * Types
    RaftRecord (..),

    -- * Codecs
    WALCodec (..),

    -- ** Built-in codec
    binaryWALCodec,
  )
where

import Control.Exception (SomeException, evaluate, try, tryJust)
import Control.Monad (guard, when)
import Control.Monad.Catch (MonadMask)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Binary (Binary)
import qualified Data.Binary as Binary
import Data.Binary.Get (runGetOrFail)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as BL
import qualified Data.ByteString.Lazy as BSL
import Data.Foldable (traverse_)
import Data.Functor ((<&>))
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.List.NonEmpty (nonEmpty)
import qualified Data.Map.Strict as Map
import qualified Data.Set as Set
import Distributed.Consensus.Raft (LogEntry (..), LogIndex, Persistence (..), Snapshot (..), SnapshotMetadata (..), Term)
import GHC.Generics (Generic)
import System.File.OsPath (withBinaryFile)
import qualified System.File.OsPath as IO
import System.IO (IOMode (..))
import System.IO.Error (isDoesNotExistError)
import qualified System.IO.File.Durable as Durable
import System.IO.WAL (WALCodec (..), WALConfig (..), append, appendMany, binaryWALCodec, replayAll, replaySegment, rotate, segmentPath, segments, withWriteAheadLog)
import System.OsPath (OsPath, decodeFS, unsafeEncodeUtf, (</>))
import qualified System.OsPath as OsPath

data RaftRecord entry node
  = LogRecord (Term, LogIndex, LogEntry entry node)
  | -- | Truncating the write-ahead log is done by changing
    -- how the read-back is done
    TruncateFrom LogIndex
  deriving (Generic)

instance (Binary entry, Binary node) => Binary (RaftRecord entry node)

-- | A function to run a Raft cluster with the provided 'Persistence'
-- instance based on a disk-backed write-ahead log.
--
-- This function takes care of all the details related to setting
-- up the log directory, rotating log files, and persisting
-- small pieces of data (e.g. terms and votes) separately
-- from the log files.
--
-- Snapshots are stored in their own file. Log files are rotated on Raft server
-- snapshot, and log files which the snapshot fully covers are deleted.
--
-- If the directory where log files should be stored doesn't exist,
-- it will be created (including its parents if needed).
withPersistence ::
  ( MonadIO m,
    Binary node,
    MonadMask m
  ) =>
  -- | Directory where files should be stored. This directory need not be empty. The
  -- Raft server will restore its state based on the contents of the directory.
  OsPath ->
  -- | Codec to encode and decode data to/from the log. If you don't want to choose,
  -- just use 'binaryWALCodec'. If you want to squeeze as much performance as you can,
  -- you will need to created your own 'WALCodec'.
  --
  -- This codec is only relevant for data in the write-ahead log. Smaller pieces of data
  -- (e.g. a server's current term or commit index) is serialized to small files
  -- using the 'Binary' instance.
  WALCodec (RaftRecord entry node) ->
  -- | Codec to encode and decode snapshots
  WALCodec (Snapshot node result state) ->
  -- | Continuation
  (Persistence entry node result state m -> m a) ->
  m a
withPersistence dir codec snapshotCodec f = do
  withWriteAheadLog
    codec
    ( WALConfig
        { maxSegmentBytes = maxBound, -- Rotation happens on snapshot
          directory = walDir
        }
    )
    $ \wal ->
      let persistence =
            -- In our persistence scheme, log entries are stored in the write-ahead log,
            -- while snapshots, votes and terms are stored in local files. This is to show how we can mix things
            -- inside the same persistence layer. In practice, you might want to put everything in
            -- the write-ahead log.
            --
            -- The snapshot is written asynchronously, while log entries keep being appended. Log entries
            -- appended after the snapshot was taken (but before it was written) may be in any segment,
            -- so the log is read back from all segments, and not only the active one.
            --
            -- We prevent long recovery by deleting known old segments automatically
            Persistence
              { readLogEntriesFrom = \_ -> readLogEntries wal,
                writeLogEntry = \_processId -> traverse_ (appendMany wal) . nonEmpty . map LogRecord,
                truncateLogEntriesFrom = \_processId -> append wal . TruncateFrom,
                readTerm = readTermFromFile,
                writeTerm = writeTermToFile,
                readVotedFor = readVotedForFromFile,
                writeVotedFor = writeVotedForToFile,
                readSnapshot = readSnapshotFromFile,
                writeSnapshot = writeSnapshotToFile wal,
                readCommitIndex = readCommitIndexFromFile,
                writeCommitIndex = writeCommitIndexToFile
              }
       in f persistence
  where
    readLogEntries wal minLogIndex = do
      ref <- liftIO $ newIORef mempty
      -- We deliberately use a Map since WAL doesn't support overwriting.
      -- "Overwriting" the WAL is done by writing the latest record instead.
      replayAll
        wal
        ( \case
            LogRecord (term, logIx, entry) ->
              when (logIx >= minLogIndex) (modifyIORef' ref (Map.insert (term, logIx) entry))
            TruncateFrom logIndex ->
              modifyIORef' ref (Map.filterWithKey (\(_term, ix) _entry -> ix < logIndex))
        )
      liftIO (readIORef ref)
        <&> Map.toAscList
        <&> map (\((t, ix), e) -> (t, ix, e))

    walDir = dir </> unsafeEncodeUtf "wal"
    snapshotFile = dir </> unsafeEncodeUtf "snapshot"
    termFile = dir </> unsafeEncodeUtf "term"
    voteFile term = dir </> unsafeEncodeUtf "vote" <> OsPath.unsafeEncodeUtf (show (toInteger term))
    commitIndexFile = dir </> unsafeEncodeUtf "commit_index"

    -- Note that it's important to decode inside the `try`, with `evaluate`, since otherwise
    -- a torn file might fail to be decoded.
    --
    -- BS.readFile is required to read the entire file strictly. Otherwise, subsequent writes might
    -- fail due to resource contention
    readSafe :: (Binary a) => OsPath -> IO (Either SomeException a)
    readSafe fp = try (decodeFS fp >>= BS.readFile >>= evaluate . Binary.decode . BL.fromStrict)

    readTermFromFile _node =
      liftIO $
        readSafe termFile >>= either (\(_ :: SomeException) -> pure 0) pure

    writeTermToFile _node = writeDurably termFile

    readCommitIndexFromFile _node =
      liftIO $
        readSafe commitIndexFile
          >>= either (\(_ :: SomeException) -> pure 0) pure
    -- Recall that the commit index doesn't need to be persisted durably like other parts of the
    -- Raft state. By using 'writeFile' instead of something more durable, we considerably increase the
    -- throughput of a Raft cluster (at least 2x on my laptop)
    writeCommitIndexToFile _node = liftIO . IO.writeFile commitIndexFile . Binary.encode

    readVotedForFromFile _node term =
      liftIO $
        try
          ( withBinaryFile (voteFile term) ReadMode $ \h ->
              BSL.hGetContents h
                <&> runGetOrFail Binary.get
                >>= \case
                  Left (_, _, errmsg) -> fail errmsg
                  Right (_, _, v) -> pure v
          )
          >>= either (\(_ :: SomeException) -> pure Nothing) (pure . Just)

    writeVotedForToFile _node term Nothing = liftIO $ Durable.removeFileDurable (voteFile term)
    writeVotedForToFile _node term (Just v) = writeDurably (voteFile term) v

    readSnapshotFromFile _node =
      liftIO $
        tryJust (guard . isDoesNotExistError) (decodeFS snapshotFile >>= BS.readFile) >>= \case
          Left () -> pure Nothing
          Right bytes -> either (\err -> fail ("snapshot file: " <> err)) (pure . Just) (decodeEntry snapshotCodec bytes)

    writeSnapshotToFile wal _node snap = do
      liftIO $ Durable.writeFileAtomic snapshotFile (BL.toStrict (BB.toLazyByteString (encodeEntry snapshotCodec snap)))
      -- Deleting segments is only safe once the snapshot is durable. Rotating means that
      -- the segments inspected below are no longer being appended to.
      active <- rotate wal
      olds <- takeWhile (< active) . Set.toAscList <$> segments wal
      dropCovered (smLastIncludedIndex (sMetadata snap)) olds
      where
        -- Delete segments, oldest first, until one holds an entry the snapshot doesn't cover. This keeps the
        -- remaining segments contiguous, and a crash part-way only leaves extra segments behind.
        dropCovered _ [] = pure ()
        dropCovered upTo (seg : rest) = do
          ref <- liftIO $ newIORef 0
          replaySegment wal seg $ \case
            LogRecord (_term, logIx, _entry) -> modifyIORef' ref (max logIx)
            TruncateFrom {} -> pure ()
          lastIx <- liftIO (readIORef ref)
          when (lastIx <= upTo) $ do
            liftIO $ Durable.removeFileDurable (walDir </> segmentPath seg)
            dropCovered upTo rest

writeDurably :: (MonadIO m, Binary a) => OsPath -> a -> m ()
writeDurably file =
  liftIO
    . Durable.writeFileAtomic file
    . BSL.toStrict
    . Binary.encode
