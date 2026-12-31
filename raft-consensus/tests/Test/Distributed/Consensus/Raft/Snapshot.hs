{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE TupleSections #-}

module Test.Distributed.Consensus.Raft.Snapshot (tests) where

import Control.Concurrent.Class.MonadSTM (atomically, modifyTVar', newTQueueIO, newTVarIO, readTQueue, readTVarIO, retry, writeTQueue)
import Control.Monad.Class.MonadTimer (threadDelay)
import Control.Monad.IOSim (runSimOrThrow)
import qualified Data.Map.Strict as Map
import qualified Data.Sequence as Seq
import qualified Data.Set as Set
import Data.Void (absurd)
import Distributed.Consensus.Raft
  ( AppendEntries (..),
    ClusterConfiguration (Simple),
    ClusterState (..),
    Config (..),
    Implementation (..),
    InstallSnapshot (..),
    LogEntry (..),
    LogIndex,
    Networking (..),
    Persistence (..),
    RPC (..),
    Snapshot (..),
    SnapshotMetadata (..),
    StateMachineStep (..),
    Term,
    ephemeralPersistence,
    nullTracer,
    withRaftServer,
  )
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (testCase, (@?=))

tests :: TestTree
tests =
  testGroup
    "Snapshots"
    [ testCase "Log entries persisted after a replaced log are truncated" $
        -- Node 1 has entries 1-20 from term 2, but the leader's snapshot says that entry 15 is from term 3.
        -- Entries 16-20 are not part of the log anymore, so they should be truncated
        persistedLogAfter
          [ appendEntries 2 (0, 0) (replicate 20 2),
            installSnapshot 3 (snapshotAt 15 3),
            appendEntries 3 (15, 3) [3, 3]
          ]
          @?= [(16, 3), (17, 3)],
      testCase "A snapshot older than the current one is not persisted" $
        persistedSnapshotsAfter
          [ installSnapshot 2 (snapshotAt 15 2),
            installSnapshot 2 (snapshotAt 10 2)
          ]
          @?= [15]
    ]

type Node = Int

type Entry = ()

type Result = ()

type State = Int

type Script = [RPC Entry Node Result State]

leader :: Node
leader = 2

appendEntries :: Term -> (LogIndex, Term) -> [Term] -> RPC Entry Node Result State
appendEntries term (prevIx, prevTerm) entryTerms =
  AE
    AppendEntries
      { aeLeaderTerm = term,
        aeLeaderNode = leader,
        aePreviousLogIndex = prevIx,
        aePreviousLogTerm = prevTerm,
        -- The entries don't matter, we only care about their terms
        aeEntries = Seq.fromList [(entryTerm, LogEntryLeaderChange) | entryTerm <- entryTerms],
        aeCommitIndex = 0,
        aeReadOnlySeqNum = 0
      }

installSnapshot :: Term -> Snapshot Node Result State -> RPC Entry Node Result State
installSnapshot term snapshot = IS $ InstallSnapshot {isLeaderTerm = term, isLeaderNode = leader, isSnapshot = snapshot}

snapshotAt :: LogIndex -> Term -> Snapshot Node Result State
snapshotAt ix term =
  Snapshot
    { sMetadata = SnapshotMetadata {smLastIncludedIndex = ix, smLastIncludedTerm = term},
      sData = 0,
      sSessionCache = Map.empty,
      sCluster = Simple (Set.fromList [1, leader])
    }

runFollower :: Script -> ([(LogIndex, Term)], [LogIndex])
runFollower script = runSimOrThrow $ do
  rpcs <- newTQueueIO
  logVar <- newTVarIO Map.empty
  snapshotsVar <- newTVarIO []
  let blockForever = atomically retry
      impl =
        Implementation
          { persistence =
              ephemeralPersistence
                { writeLogEntry = \_ batch ->
                    atomically $ modifyTVar' logVar (Map.fromList [(ix, (term, entry)) | (term, ix, entry) <- batch] <>),
                  truncateLogEntriesFrom = \_ from ->
                    atomically $ modifyTVar' logVar (Map.filterWithKey (\ix _ -> ix < from)),
                  writeSnapshot = \_ snapshot ->
                    atomically $ modifyTVar' snapshotsVar (<> [smLastIncludedIndex (sMetadata snapshot)])
                },
            stateMachine = \() -> Transition (,()),
            stateMonitor = absurd, -- feature turned off
            networking =
              Networking
                { sendRPC = \_ _ -> pure (),
                  sendRPCResult = \_ _ -> pure (),
                  sendClientResponse = \_ _ -> pure (),
                  sendAdminResponse = \_ _ -> pure (),
                  receiveRPC = atomically (readTQueue rpcs),
                  receiveRPCResult = blockForever,
                  receiveClientRequests = blockForever,
                  receiveAdminRequest = blockForever
                },
            tracer = nullTracer
          }
      config =
        Config
          { nodeId = 1,
            -- We don't want an election to happen
            electionTimeoutRange = (maxBound, maxBound),
            heartBeatTimeout = 100_000,
            randomSeed = 0,
            maxLogLength = Nothing,
            maxHistoryLength = Nothing
          }
  withRaftServer config (InCluster (Set.singleton leader)) 0 impl $ do
    -- The time delay allows for background threads to run
    mapM_ (\rpc -> atomically (writeTQueue rpcs rpc) >> threadDelay 10_000) script
  persisted <- readTVarIO logVar
  snapshots <- readTVarIO snapshotsVar
  pure ([(ix, term) | (ix, (term, _)) <- Map.toAscList persisted, ix > maximum (0 : snapshots)], snapshots)

persistedLogAfter :: Script -> [(LogIndex, Term)]
persistedLogAfter = fst . runFollower

persistedSnapshotsAfter :: Script -> [LogIndex]
persistedSnapshotsAfter = snd . runFollower
