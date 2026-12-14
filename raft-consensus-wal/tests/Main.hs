{-# LANGUAGE ScopedTypeVariables #-}

module Main (main) where

import qualified Data.Map.Strict as Map
import qualified Data.Set as Set
import Distributed.Consensus.Raft
  ( ClusterConfiguration (Simple),
    LogEntry (..),
    LogIndex,
    Persistence (..),
    Snapshot (..),
    SnapshotMetadata (..),
    Term,
  )
import Distributed.Consensus.Raft.WAL (binaryWALCodec, withPersistence)
import System.Directory.OsPath (listDirectory)
import System.IO.Temp (withSystemTempDirectory)
import System.OsPath (encodeFS, unsafeEncodeUtf, (</>))
import Test.Tasty (defaultMain, testGroup)
import Test.Tasty.HUnit (testCase, (@?=))

main :: IO ()
main =
  defaultMain $
    testGroup
      "raft-consensus-wal"
      [ testCase "entries appended while a snapshot is being written are recovered" $ do
          result <- afterRestart $ \p -> do
            writeLogEntry p 1 (logEntries [1 .. 10])
            writeLogEntry p 1 (logEntries [11 .. 13])
            writeSnapshot p 1 (snapshotAt 10)
            writeLogEntry p 1 (logEntries [14, 15])
          -- Two segments: the first still holds entries 11-13
          result @?= (10, [11 .. 15], 2),
        testCase "segments covered by a snapshot are deleted" $ do
          result <- afterRestart $ \p -> do
            writeLogEntry p 1 (logEntries [1 .. 10])
            writeSnapshot p 1 (snapshotAt 10)
            writeLogEntry p 1 (logEntries [11, 12])
            writeSnapshot p 1 (snapshotAt 12)
          result @?= (12, [], 1),
        testCase "no snapshot means no snapshot is recovered" $ do
          result <- afterRestart $ \p -> writeLogEntry p 1 (logEntries [1 .. 3])
          result @?= (0, [1 .. 3], 1)
      ]

-- Nodes are 'Int', and entries and state machine are trivial
type P =
  Persistence
    () -- entries
    Int -- nodes
    () -- result
    Int -- state
    IO

logEntries :: [LogIndex] -> [(Term, LogIndex, LogEntry () Int)]
logEntries ixs = [(1, ix, LogEntryLeaderChange) | ix <- ixs]

snapshotAt :: LogIndex -> Snapshot Int () Int
snapshotAt ix =
  Snapshot
    { sMetadata = (SnapshotMetadata {smLastIncludedIndex = ix, smLastIncludedTerm = 1}),
      sData = 0,
      sSessionCache = Map.empty,
      sCluster = Simple (Set.singleton 1)
    }

afterRestart :: (P -> IO ()) -> IO (LogIndex, [LogIndex], Int)
afterRestart before = withSystemTempDirectory "raft-consensus-wal" $ \d -> do
  dir <- encodeFS d
  withPersistence dir binaryWALCodec binaryWALCodec before
  withPersistence dir binaryWALCodec binaryWALCodec $ \(p :: P) -> do
    snapIx <- maybe 0 (smLastIncludedIndex . sMetadata) <$> readSnapshot p 1
    recovered <- readLogEntriesFrom p 1 (snapIx + 1)
    segs <- listDirectory (dir </> unsafeEncodeUtf "wal")
    pure (snapIx, [ix | (_, ix, _) <- recovered], length segs)
