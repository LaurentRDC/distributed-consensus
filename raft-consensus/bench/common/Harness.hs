{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE TupleSections #-}

module Harness
  ( ScenarioInputs (..),
    clusterScenario,
    Cluster (..),
    Storage (..),
    Network (..),
    startCluster,
    stopCluster,

    -- * State machine
    Command (..),
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (Async, async, cancel, forConcurrently_, link, race_)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Concurrent.STM (TQueue, atomically, flushTQueue, newTQueueIO, readTQueue, retry, writeTQueue)
import Control.DeepSeq (NFData)
import Control.Monad (forM, forever, unless)
import Data.ByteString (ByteString)
import qualified Data.ByteString.Char8 as BS8
import Data.Functor ((<&>))
import Data.IntMap.Strict (IntMap)
import qualified Data.IntMap.Strict as IntMap
import Data.List.NonEmpty (NonEmpty ((:|)), nonEmpty)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Set (Set)
import qualified Data.Set as Set
import Data.Void (Void, absurd)
import Data.Word (Word64)
import Distributed.Consensus.Raft
  ( Config (..),
    Implementation (..),
    Microseconds,
    Networking (..),
    Persistence (..),
    RPC,
    RPCResult,
    StateMachineStep (..),
    ephemeralPersistence,
    runRaftServer,
  )
import qualified Distributed.Consensus.Raft as Raft
import Distributed.Consensus.Raft.Admin (AdminRequest, AdminResponse)
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    ClientRequest,
    ClientResponse,
    SessionError (..),
    sendClientRequest,
  )
import qualified Distributed.Consensus.Raft.Client as Client
import GHC.Generics (Generic)

data Cluster = Cluster
  { clients :: [Command -> IO Result],
    runShutDown :: IO ()
  }

startCluster :: ScenarioInputs -> Storage -> Network -> Int -> IO Cluster
startCluster scenario storage network nClients = do
  harness <- benchHarness storage network scenario nClients
  serversTid <- async (runServers harness)
  link serversTid

  (firstTid, firstClient) <- startClient harness (clientNodeId 0)
  -- Blocking here until the leader is known
  _ <- firstClient (Get (BS8.singleton 'a'))

  others <-
    traverse
      (startClient harness . clientNodeId)
      [1 .. nClients - 1]

  pure $
    Cluster
      { clients = firstClient : map snd others,
        runShutDown = mapM_ cancel (firstTid : map fst others) >> cancel serversTid
      }
  where
    runServers :: Harness -> IO ()
    runServers harness =
      forConcurrently_ (IntMap.elems harness.clusterServers) $ \server ->
        race_
          server.sNetwork
          ( runRaftServer
              server.sConfig
              (Raft.InCluster $ Set.fromList (map fromIntegral $ IntMap.keys harness.clusterServers))
              mempty
              server.sSpec
          )

    startClient :: Harness -> Node -> IO (Async (), Command -> IO Result)
    startClient harness self = do
      runnerVar <- newEmptyMVar
      tid <- async $
        withClient harness self $ \runClientRequest -> do
          putMVar runnerVar (request runClientRequest)
          forever (threadDelay 1_000_000)

      link tid

      (tid,) <$> takeMVar runnerVar
      where
        request run command = do
          run command >>= \case
            Right result -> pure result
            Left _ -> threadDelay 1_000 >> request run command

stopCluster :: Cluster -> IO ()
stopCluster = runShutDown

clusterScenario :: ScenarioInputs
clusterScenario =
  let numNodes = 9
   in ScenarioInputs
        { heartbeatTimeout = 10_000,
          electionTimeoutLowerBound = 100_000,
          electionTimeoutUpperBound = 300_000,
          seeds = [1 .. numNodes],
          numInitialClusterNodes = fromIntegral numNodes
        }

data ScenarioInputs
  = ScenarioInputs
  { heartbeatTimeout :: Microseconds,
    electionTimeoutLowerBound :: Microseconds,
    electionTimeoutUpperBound :: Microseconds,
    seeds :: [Word64],
    numInitialClusterNodes :: Int
  }
  deriving (Eq, Show)

data Server
  = Server
  { sConfig :: Config Node,
    sSpec :: Implementation Command Void Node Result State IO,
    sNetwork :: IO ()
  }

type Mailbox a = IntMap (TQueue a)

mkServer ::
  Storage ->
  Network ->
  NetworkFabric ->
  TQueue (IO ()) ->
  Microseconds ->
  Microseconds ->
  Microseconds ->
  Word64 ->
  Node ->
  Server
mkServer storage network fabric outgoing hbto etolb etoub seed node =
  Server
    { sConfig =
        Config
          { nodeId = node,
            electionTimeoutRange = (etolb, etoub),
            heartBeatTimeout = hbto,
            randomSeed = seed,
            maxLogLength = Nothing,
            maxHistoryLength = Nothing
          },
      sSpec =
        Implementation
          { persistence = storagePersistence storage,
            stateMachine = step,
            stateMonitor = absurd,
            networking = networkingImplementation node fabric outgoing,
            tracer = \_ -> pure ()
          },
      sNetwork = deliverInBatches network outgoing
    }

data Harness
  = Harness
  { clusterServers :: IntMap Server,
    withClient ::
      forall b.
      Node ->
      ((Command -> IO (Either SessionError Result)) -> IO b) ->
      IO b
  }

clientNodeId :: Int -> Node
clientNodeId x = Node $ clusterScenario.numInitialClusterNodes + 1 + x

benchHarness ::
  Storage ->
  Network ->
  ScenarioInputs ->
  Int ->
  IO Harness
benchHarness
  storage
  network
  (ScenarioInputs hb etlb etup s numClusterNodes)
  nClients = do
    networkFabric <-
      newNetworkFabric $
        mconcat
          [ Set.fromList (fromIntegral <$> serverNodes),
            Set.fromList (clientNodeId <$> [0 .. nClients - 1]),
            Set.singleton adminNode
          ]

    servers <- forM serverNodesWithSeeds $ \(serverSeed, n) -> do
      outgoing <- newTQueueIO
      pure (n, mkServer storage network networkFabric outgoing hb etlb etup serverSeed (fromIntegral n))

    pure $
      Harness
        { clusterServers = IntMap.fromList servers,
          withClient = \clientNode useClient ->
            Client.withSession clientNode (0 :| []) (clientSpec networkFabric clientNode) $ \session ->
              useClient
                ( \c ->
                    Client.withRequest session c (`Client.sendRequest` maxBound)
                )
        }
    where
      adminNode = -1

      serverNodes = [0 .. numClusterNodes - 1]
      serverNodesWithSeeds = zip (take numClusterNodes s) serverNodes

      clientSpec fabric clientNode =
        ClientImplementation
          { sendClientRequest =
              -- No latency because that's not due to the cluster
              send 0 fabric.requestsMailbox,
            receiveClientResponse =
              receive fabric.responsesMailbox clientNode,
            -- We should generate a random session ID in normal circumstances,
            -- but for a benchmark this doesn't matter
            generateClientNonce = Client.randomNonce,
            clientRetryPolicy = Client.defaultRetryPolicy,
            clientHeartbeatInterval = Client.defaultHeartbeatInterval
          }

send :: Int -> IntMap (TQueue a) -> Node -> a -> IO ()
send latency mailbox node message =
  case IntMap.lookup (fromIntegral node) mailbox of
    Nothing -> error $ "Mailbox badly configures: missing node " <> show node
    Just queue -> threadDelay latency >> atomically (writeTQueue queue message)

receive :: IntMap (TQueue a) -> Node -> IO a
receive mailbox node =
  case IntMap.lookup (fromIntegral node) mailbox of
    Nothing -> error $ "Mailbox badly configures: missing node " <> show node
    Just queue -> atomically $ readTQueue queue

receiveAll :: IntMap (TQueue a) -> Node -> IO (NonEmpty a)
receiveAll mailbox node =
  case IntMap.lookup (fromIntegral node) mailbox of
    Nothing -> error $ "Mailbox badly configures: missing node " <> show node
    Just queue ->
      atomically $
        flushTQueue queue <&> nonEmpty >>= \case
          Nothing -> retry
          Just xs -> pure xs

-- Storage technologies

data Storage
  = EphemeralStorage
  | SimulatedDisk Microseconds

instance Show Storage where
  show EphemeralStorage = "ephemeral storage"
  show (SimulatedDisk us) =
    "persistence latency = "
      <> show (fromIntegral us `div` (1000 :: Int))
      <> "ms"

storagePersistence :: Storage -> Persistence Command Node Result State IO
storagePersistence EphemeralStorage = ephemeralPersistence
storagePersistence (SimulatedDisk latency) =
  let durableWrite = threadDelay (fromIntegral latency)
   in ephemeralPersistence
        { writeLogEntry = \_ entries -> unless (null entries) durableWrite,
          truncateLogEntriesFrom = \_ _ -> durableWrite,
          writeTerm = \_ _ -> durableWrite,
          writeVotedFor = \_ _ _ -> durableWrite,
          writeSnapshot = \_ _ -> durableWrite,
          writeCommitIndex = \_ _ -> pure () -- does not need to be durable
        }

-- Network technologies
data Network
  = Instant
  | SimulatedLatency Microseconds

instance Show Network where
  show Instant = "instant network"
  show (SimulatedLatency us) =
    "network latency = "
      <> show (fromIntegral us `div` (1000 :: Int))
      <> "ms"

-- | Messages between cluster nodes are placed in the sender's queue, which never blocks the sender.
-- The messages are then delivered in batches: everything waiting is flushed, and the latency is paid
-- /once/ per batch. This represents the best-case scenario for a 'Networking' implementation
deliverInBatches :: Network -> TQueue (IO ()) -> IO ()
deliverInBatches network outgoing =
  forever $ do
    deliveries <- atomically $ flushTQueue outgoing >>= \case [] -> retry; xs -> pure xs
    threadDelay latency
    sequence_ deliveries
  where
    latency = case network of Instant -> 0; SimulatedLatency lats -> fromIntegral lats

networkingImplementation :: Node -> NetworkFabric -> TQueue (IO ()) -> Networking Command Void Node Result State IO
networkingImplementation node fabric outgoing =
  Networking
    { sendRPC = enqueue fabric.rpcMailbox,
      sendRPCResult = enqueue fabric.rpcResultsMailbox,
      sendClientResponse = send 0 fabric.responsesMailbox, -- latency to/from client is not counter
      sendAdminResponse = send 0 fabric.adminResponsesMailbox,
      receiveRPC = receive fabric.rpcMailbox node,
      receiveRPCResult = receive fabric.rpcResultsMailbox node,
      receiveClientRequests = receiveAll fabric.requestsMailbox node,
      receiveAdminRequest = receive fabric.adminMailbox node
    }
  where
    enqueue mailbox to message = atomically $ writeTQueue outgoing (send 0 mailbox to message)

data NetworkFabric
  = NetworkFabric
  { rpcMailbox :: Mailbox (RPC Command Node Result State),
    rpcResultsMailbox :: Mailbox (RPCResult Node Result),
    requestsMailbox :: Mailbox (ClientRequest Command Void Node),
    responsesMailbox :: Mailbox (ClientResponse Node Result),
    adminMailbox :: Mailbox (AdminRequest Node),
    adminResponsesMailbox :: Mailbox (AdminResponse Node)
  }

newNetworkFabric :: Set Node -> IO NetworkFabric
newNetworkFabric nodes =
  NetworkFabric
    <$> newMailbox
    <*> newMailbox
    <*> newMailbox
    <*> newMailbox
    <*> newMailbox
    <*> newMailbox
  where
    newMailbox =
      IntMap.fromList
        <$> traverse
          (\n -> (fromIntegral n,) <$> newTQueueIO)
          (Set.toList nodes)

-- Simple key-value store

newtype Node = Node Int
  deriving (Eq, Show, Bounded, Enum, Num, Ord, Real, Integral)

type State = Map ByteString ByteString

data Command
  = Put !ByteString !ByteString
  | Delete !ByteString
  | Get !ByteString
  deriving (Eq, Ord, Show)

data Result
  = Value !ByteString
  | Ok
  | Err
  deriving (Eq, Show, Generic)

instance NFData Result

step :: Command -> StateMachineStep Result State
step (Put k v) = Transition $ \state -> (Map.insert k v state, Ok)
step (Delete k) = Transition $ \state -> (Map.delete k state, Ok)
step (Get k) = Read $ \state -> maybe Err Value (Map.lookup k state)
