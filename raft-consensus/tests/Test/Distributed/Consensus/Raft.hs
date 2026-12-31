{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

module Test.Distributed.Consensus.Raft
  ( tests,
  )
where

import Control.Concurrent.Class.MonadMVar (MVar, newEmptyMVar, putMVar, readMVar, takeMVar)
import Control.Concurrent.Class.MonadSTM (MonadSTM (check), TQueue, TVar, atomically, flushTQueue, modifyTVar', newTQueueIO, newTVarIO, readTQueue, readTVar, readTVarIO, retry, writeTQueue, writeTVar)
import qualified Control.Concurrent.Linearizable as Linearizable
import Control.Exception (Exception)
import Control.Monad (forever, replicateM, replicateM_, unless, void)
import Control.Monad.Class.MonadAsync (async, asyncThreadId, concurrently_, forConcurrently_, link, race_, wait, waitCatch, withAsync)
import Control.Monad.Class.MonadFork (ThreadId, throwTo)
import Control.Monad.Class.MonadTest (exploreRaces)
import Control.Monad.Class.MonadTime (getMonotonicTimeNSec)
import Control.Monad.Class.MonadTimer (threadDelay, timeout)
import Control.Monad.IOSim (ExplorationOptions, IOSim, ScheduleControl (ControlDefault), controlSimTrace, exploreSimTrace, runSimTrace, traceM)
import Control.Retry (constantDelay)
import Data.Foldable (for_, traverse_)
import Data.Functor ((<&>))
import Data.IntMap (IntMap)
import qualified Data.IntMap.Strict as IntMap
import qualified Data.IntSet as IntSet
import Data.List (zip4)
import Data.List.NonEmpty (NonEmpty, nonEmpty)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromJust)
import Data.Set (Set)
import qualified Data.Set as Set
import qualified Data.Text.Lazy as Text
import Data.Word (Word64)
import qualified Debug.Trace as Debug
import Distributed.Consensus.Raft
  ( ClusterConfiguration (..),
    ClusterState,
    ClusterView (..),
    Config (..),
    Implementation (..),
    LogEntry,
    LogIndex,
    Networking (..),
    Nonce (..),
    Persistence (..),
    RPC,
    RPCResult,
    RaftTrace (..),
    SessionError (..),
    Snapshot,
    Term,
    runRaftServer,
    simpleConfig,
  )
import qualified Distributed.Consensus.Raft as Raft
import Distributed.Consensus.Raft.Admin
  ( AdminCommandResult (ClusterConfigurationIs),
    AdminImplementation (..),
    AdminRequest,
    AdminResponse,
    AdminSession,
    Microseconds,
  )
import qualified Distributed.Consensus.Raft.Admin as Admin
import Distributed.Consensus.Raft.Client (ClientImplementation (..), ClientOperation (..), ClientRequest, ClientRequestId, ClientResponse, ClientSession, Request (..), RequestPayload (..), Response (..), ResponsePayload (..), sendClientRequest)
import qualified Distributed.Consensus.Raft.Client as Client
import System.Random (RandomGen, mkStdGen64, randomR, uniformR)
import System.Random.Stateful (runStateGen, uniformDoublePositive01M)
import Test.Distributed.Consensus.Raft.Client (RaftClientTrace (..), StreamTrace (..), checkLinearizability)
import Test.Distributed.Consensus.Raft.Options (EnduranceDuration (EnduranceDuration), PrintTrace (..), setNumRacyTests, withEnduranceDurationOption, withExplorationOptions, withPrintTraceOption)
import Test.Distributed.Consensus.Raft.Properties (FaultInjection (..), allProperties, streamSeesEveryTransitionProperty)
import Test.Distributed.Consensus.Raft.Scenario (checkScenario)
import qualified Test.Distributed.Consensus.Raft.Session as Session
import qualified Test.Distributed.Consensus.Raft.Snapshot as Snapshot
import Test.StateMachine (Command, Key (..), Node (Node), Result, State, Watch (..), randomCommands, step, watch, watchFires, watchStep)
import Test.Tasty (TestTree, localOption, testGroup)
import Test.Tasty.QuickCheck
  ( Arbitrary (arbitrary),
    Gen,
    Property,
    QuickCheckTests (QuickCheckTests),
    Testable (property),
    chooseBoundedIntegral,
    counterexample,
    elements,
    forAll,
    forAllBlind,
    ioProperty,
    label,
    testProperty,
    vectorOf,
  )
import Text.Pretty.Simple (pShow)
import Prelude hiding (read)

tests :: TestTree
tests =
  testGroup
    "Raft"
    [ testGroup
        "Deterministic simulation tests"
        [ testGroup
            "No fault injection"
            [ testClusterWithoutRaces NoFaultInjection,
              testClusterWithRaces NoFaultInjection
            ],
          testGroup
            "With fault injection"
            [ testClusterWithoutRaces FaultInjection,
              testClusterWithRaces FaultInjection
            ],
          testGroup
            "Endurance"
            [enduranceTest]
        ],
      testGroup
        "Session tests"
        [ Session.tests
        ],
      Snapshot.tests
    ]

testClusterWithoutRaces :: FaultInjection -> TestTree
testClusterWithoutRaces faultInjection =
  withPrintTraceOption $ \printOrNot ->
    testProperty "Cluster properties without schedule exploration" $
      propClusterWith printOrNot Default faultInjection

testClusterWithRaces :: FaultInjection -> TestTree
testClusterWithRaces faultInjection =
  withPrintTraceOption $ \printOrNote ->
    setNumRacyTests $
      withExplorationOptions $ \updateExplorationOptions ->
        testProperty "Cluster properties with schedule exploration" $
          propClusterWith printOrNote (Explore updateExplorationOptions) faultInjection

data ScheduleExploration
  = Default -- No race exploration
  | Explore (ExplorationOptions -> ExplorationOptions)

propClusterWith ::
  PrintTrace ->
  ScheduleExploration ->
  FaultInjection ->
  Property
propClusterWith printTrace scheduling faultInjection =
  property $
    forAll (genScenarioInputs faultInjection) $
      \scenarioInputs ->
        let scenario :: IOSim s () -> IOSim s ()
            scenario raceOrNot = runScenario debug faultInjection raceOrNot scenarioInputs

            runChecks =
              checkScenario
                (allProperties @Command @Node @Result @State watchFires faultInjection)
                (streamSeesEveryTransitionProperty faultInjection (watchStep EveryChange) Map.empty)
                -- we accumulate client events in reverse order for performance reasons
                (flip (:))
                []
                (checkLinearizability . reverse)
         in counterexample (Text.unpack $ pShow scenarioInputs) $
              case scheduling of
                Default -> runChecks (controlSimTrace Nothing ControlDefault (scenario (pure ())))
                Explore updateExplorationOptions ->
                  exploreSimTrace updateExplorationOptions (scenario exploreRaces) (const runChecks)
  where
    debug :: forall a. (Show a) => a -> a
    debug = case printTrace of
      PrintTrace False -> id
      PrintTrace True -> Debug.traceShowId

enduranceTest :: TestTree
enduranceTest =
  withPrintTraceOption $ \printTrace ->
    withEnduranceDurationOption $ \(EnduranceDuration seconds) ->
      -- This is a single very long test
      localOption (QuickCheckTests 1)
        $ testProperty "Endurance test"
        $ propEndurance printTrace seconds

data EnduranceRunSummary = EnduranceRunSummary
  { requestsIssued :: !Int,
    requestsServed :: !Int,
    elapsedSimulatedTime :: !Word64
  }

instance Show EnduranceRunSummary where
  show summary =
    mconcat
      [ show summary.requestsIssued,
        " requests issued, ",
        show summary.requestsServed,
        " requests served, in ",
        show (summary.elapsedSimulatedTime `div` 1_000_000_000),
        " simulated seconds"
      ]

propEndurance :: PrintTrace -> Int -> Property
propEndurance printTrace seconds = ioProperty $ do
  config <- simpleConfig (Node 0) -- just to get reasonable timings. The node isn't used
  pure $
    forAllBlind (genEnduranceInputs config (1_000_000_000 * fromIntegral seconds)) $ \scenarioInputs ->
      counterexample (Text.unpack $ pShow scenarioInputs) $
        checkScenario
          (allProperties @Command @Node @Result @State watchFires FaultInjection)
          (streamSeesEveryTransitionProperty FaultInjection (watchStep EveryChange) Map.empty)
          summarizeRequest
          (EnduranceRunSummary 0 0 0)
          (\summary -> label (show summary) True)
          ( runSimTrace $
              runScenario
                ( case printTrace of
                    PrintTrace False -> id
                    PrintTrace True -> Debug.traceShowId
                )
                FaultInjection
                (pure ()) -- no racing
                scenarioInputs
          )
  where
    summarizeRequest (EnduranceRunSummary issued served elapsed) (RaftClientTrace _ event) =
      EnduranceRunSummary
        { requestsIssued = succ issued,
          requestsServed =
            maybe
              served
              (const (succ served))
              (snd (Linearizable.operation event)),
          elapsedSimulatedTime = max elapsed (Linearizable.timestampReq event)
        }

runScenario ::
  forall s.
  (forall a. (Show a) => a -> a) ->
  FaultInjection ->
  IOSim s () ->
  ScenarioInputs ->
  IOSim s ()
runScenario debug faultInjection raceOrNot scenarioInputs =
  testHarness debug scenarioInputs $ \(harness :: Harness s) -> do
    let scenario = do
          -- We need a cluster before we can register an admin session
          adminSessionVar <- newEmptyMVar
          withAsync (runServers harness (readMVar adminSessionVar)) $ \_ -> do
            -- Run servers until the clients are done interacting
            Admin.withSession harness.hAdminNode (contactNodes harness) harness.hAdminSpec $ \adminSession -> do
              putMVar adminSessionVar adminSession
              withAsync (runClients harness) $ \clients -> do
                wait clients
                -- We give an opportunity to all lone servers to leave the cluster
                -- properly before we shut everyone down.
                let shutDownNode node =
                      let tryShutDown :: Int -> IOSim s ()
                          tryShutDown 0 = pure ()
                          tryShutDown attemptsLeft =
                            Admin.withRequest adminSession Admin.ShutDown (\req -> Admin.sendRequest req scenarioInputs.electionTimeoutUpperBound (Just node))
                              <&> void
                              >>= either (const (tryShutDown (attemptsLeft - 1))) pure
                       in tryShutDown 3

                forConcurrently_ harness.loneServers $ \(server, isDone, _, _) -> do
                  takeMVar isDone
                  shutDownNode server.sConfig.nodeId
                forConcurrently_ harness.clusterServers $ \server ->
                  shutDownNode server.sConfig.nodeId
    race_
      (threadDelay scenarioTimeUpperBound >> fail "Possible infinite loop detected")
      scenario
  where
    -- In order to detect infinite loops, especially in CI,
    -- we use a *very generous* scenario timeout.
    timeStep = fromIntegral (max clientRetryTick scenarioInputs.electionTimeoutUpperBound)
    scenarioTimeUpperBound :: Int
    scenarioTimeUpperBound =
      10
        * timeStep -- Baseline
        -- To ensure all lone nodes have time to join, and then leave
        + 3
          * maximum
            ( 0
                : [ fromIntegral beforeJoin + fromIntegral beforeLeave
                  | (beforeJoin, beforeLeave) <- scenarioInputs.loneNodesWait
                  ]
            )
        -- To ensure all client requests have time to be served, we wait
        -- for the client with the most commands as if ever command
        -- was retried for the maximum number of times.
        + clientsTimeUpperBound
        -- To ensure membership changes have time to land
        + 3
          * 6 -- 6 attempts
          * timeStep
        -- Generous timeout for session registration.
        -- It needs at least 1s for the session registration, and
        -- time for a few retries (which take 100ms right now)
        -- TODO: do away with magic numbers
        + scenarioInputs.numInitialClusterNodes * 2_000_000

    clientsTimeUpperBound :: Int
    clientsTimeUpperBound = case scenarioInputs.commands of
      FixedCommands cmds ->
        maybe 0 maximum (nonEmpty $ length <$> IntMap.elems cmds)
          * requestTimeUpperBound
      CommandsUntil _ end ->
        fromIntegral (end `div` 1_000) -- 1000 == nanoseconds to microseconds
          + requestTimeUpperBound

    requestTimeUpperBound :: Int
    requestTimeUpperBound =
      fromIntegral (clientRequestTimeout scenarioInputs)
        + fromIntegral (clientRetryBudget scenarioInputs)
        + fromIntegral clientRetryTick

    contactNodes :: Harness s -> NonEmpty Node
    contactNodes harness = fromJust $ nonEmpty $ fromIntegral <$> IntMap.keys harness.clusterServers

    runServers ::
      Harness s ->
      IOSim s (AdminSession Node (IOSim s)) ->
      IOSim s ()
    runServers harness awaitAdminSession = do
      -- This is the point where we can mark this thread "racy"
      -- (by default, it is not).
      --
      -- The benefit of NOT marking this racy is to explore many more of the initial
      -- parameter space (more 'ScenarioInputs's).
      --
      -- The benefit of marking this racy is to explore races within fewer initial
      -- conditions
      raceOrNot
      concurrently_
        -- Cluster nodes
        ( forConcurrently_ (IntMap.elems harness.clusterServers) $ \server ->
            runServerWithFaults
              server
              (Raft.InCluster $ Set.fromList (map fromIntegral $ IntMap.keys harness.clusterServers))
        )
        -- Lone nodes
        ( forConcurrently_ (IntMap.elems harness.loneServers) $ \(server, isDone, waitToJoin, waitToLeave) ->
            concurrently_
              ( do
                  let node = server.sConfig.nodeId
                      -- A node that stayed in the cluster, so we have somebody
                      -- to ask about the committed configuration. Asking the
                      -- node that is leaving would never work: it never learns
                      -- that it is out.
                      contact =
                        fromIntegral
                          $ fst
                          $ fromJust
                          $ IntSet.minView (IntMap.keysSet harness.clusterServers)
                      betweenAttempts = snd server.sConfig.electionTimeoutRange
                      requestTimeout = 3 * server.sConfig.heartBeatTimeout

                  threadDelay (fromIntegral waitToJoin)
                  adminSession <- awaitAdminSession
                  untilJoined adminSession contact requestTimeout betweenAttempts node $
                    Admin.withRequest adminSession (Admin.JoinCluster contact) (\req -> Admin.sendRequest req maxBound (Just node))

                  threadDelay (fromIntegral waitToLeave)
                  untilLeft adminSession contact requestTimeout betweenAttempts node $
                    Admin.withRequest adminSession Admin.LeaveCluster (\req -> Admin.sendRequest req maxBound (Just node))

                  putMVar isDone ()
              )
              (runServerWithFaults server Raft.LoneNode)
        )

    clientsDone :: Word64 -> Bool
    clientsDone now = case scenarioInputs.commands of
      FixedCommands _ -> False
      CommandsUntil _ end -> now >= end

    clientCommands :: Int -> [Command]
    clientCommands client = case scenarioInputs.commands of
      FixedCommands cmds -> cmds IntMap.! client
      CommandsUntil seed _ -> randomCommands (mkStdGen64 (seed + fromIntegral client))

    runClients ::
      Harness s ->
      IOSim s ()
    runClients harness = do
      clientsFinished <- newTVarIO 0
      streamOpened <- newTVarIO False
      forConcurrently_ (IntMap.toList harness.hClients) $ \(clientNode, clientImplementation) ->
        Client.withSession (fromIntegral clientNode) (contactNodes harness) clientImplementation $ \runClientAction -> do
          let allClientsFinished =
                readTVar clientsFinished >>= \n -> unless (n == IntMap.size harness.hClients) retry

              runCommands =
                runClient
                  (fromIntegral clientNode)
                  runClientAction
                  -- In principle, there is no upper bound on how long a
                  -- client can wait to receive a message. I'm putting a generous
                  -- bound here because I have seen situations where the client never
                  -- receives a reply (due to a bug)
                  (clientRequestTimeout scenarioInputs)
                  (clientCommands (clientNode - minClientNode))
              issueRequests =
                withAsync (runMonitors runClientAction) $ \monitors -> do
                  link monitors
                  -- The stream must witness every state transition
                  atomically $ readTVar streamOpened >>= check
                  runCommands
                  -- Monitors must outlive the commands of all clients
                  atomically $ modifyTVar' clientsFinished (+ 1)
                  atomically allClientsFinished
                  threadDelay (fromIntegral scenarioInputs.electionTimeoutUpperBound)

              streamChanges = do
                let opened = atomically $ writeTVar streamOpened True
                Client.withStreamingMonitor
                  runClientAction
                  EveryChange
                  ( \pull -> do
                      opened
                      race_
                        (forever $ pull >>= traverse_ (traceM . Streamed))
                        (atomically allClientsFinished >> threadDelay (fromIntegral scenarioInputs.electionTimeoutUpperBound))
                  )
                  >>= \case
                    Right () -> pure ()
                    -- With faults, the history may not reach back far enough
                    Left MonitorFailed | FaultInjection <- faultInjection -> do
                      traceM (StreamAborted @Result)
                      opened
                    Left err -> fail (show err)

          -- Only one client is streaming changes
          if clientNode == minClientNode
            then concurrently_ streamChanges issueRequests
            else issueRequests
      where
        runMonitors session =
          forConcurrently_ [w | key <- [A, B, C], w <- [NextWriteTo key, KeyEquals key 1]] $ \w ->
            replicateM_ 3 $ do
              threadDelay (fromIntegral clientRetryTick)
              Client.awaitMonitor session w >>= \case
                Right _ -> pure ()
                -- With faults, the history may not reach back far enough
                Left MonitorFailed | FaultInjection <- faultInjection -> pure ()
                Left err -> fail (show err)

        minClientNode = IntSet.findMin $ IntMap.keysSet harness.hClients

        runClient ::
          Node ->
          ClientSession Command Watch Node Result (IOSim s) ->
          -- \| Single request timeout
          Microseconds ->
          [Command] ->
          IOSim s ()
        runClient clientNode session maxTime = continue
          where
            continue remaining = do
              now <- getMonotonicTimeNSec
              unless (clientsDone now) $ go remaining

            go [] = pure ()
            go (command : rest) = do
              start <- getMonotonicTimeNSec
              Client.withRequest session command attempt >>= \case
                Just result -> do
                  end <- getMonotonicTimeNSec
                  traceM (RaftClientTrace clientNode (Linearizable.Event start end (command, Just result)))
                Nothing ->
                  traceM (RaftClientTrace clientNode (Linearizable.Event start maxBound (command, Nothing @Result)))
              continue rest
              where
                attempt payload = attemptsLeft retryAttempts
                  where
                    -- We purposefully retry A LOT to exercise the client idempotency system.
                    retryAttempts = 10 :: Int
                    perAttempt = max 1 (maxTime `div` fromIntegral retryAttempts)

                    attemptsLeft n = do
                      threadDelay (fromIntegral clientRetryTick)
                      Client.sendRequest payload perAttempt >>= \case
                        Left Timeout | n > 1 -> attemptsLeft (n - 1)
                        Left Timeout ->
                          giveUp $
                            "no response at all within "
                              <> show (toInteger maxTime)
                              <> " microseconds"
                        (Left NoKnownLeader) | n > 1 -> attemptsLeft (n - 1)
                        (Left NoKnownLeader) -> giveUp "No cluster leader known"
                        Left (ExpiredSession _) -> fail "Expired session"
                        Left MonitorFailed -> fail "Only returned for monitors"
                        (Right result) -> pure (Just result)

                    giveUp why =
                      case faultInjection of
                        -- In a real Raft cluster (i.e. subject to faults), there's no guarantee of liveness.
                        -- That's the price to pay for strong consistency.
                        --
                        -- This means we can be stuck in a situation where a cluster is so faulty, that it
                        -- literally cannot serve any requests -- think of an election + crash loop. Thus,
                        -- giving up in this context means letting go.
                        --
                        -- A Raft cluster that is NOT subject to faults has no excuse for not eventually
                        -- service client requests, hence the use of 'fail'
                        FaultInjection -> pure Nothing
                        NoFaultInjection ->
                          fail $
                            "Client could not get "
                              <> show command
                              <> " served, and no node in this scenario can crash: "
                              <> why

data ScenarioInputs
  = ScenarioInputs
  { heartbeatTimeout :: Microseconds,
    electionTimeoutLowerBound :: Microseconds,
    electionTimeoutUpperBound :: Microseconds,
    seeds :: [Word64],
    faultProbabilities :: [Double],
    partitionSeed :: Word64,
    partitionProbability :: Double,
    numInitialClusterNodes :: Int,
    numInitialLoneNodes :: Int,
    numClientNodes :: Int,
    clientHeartbeat :: Microseconds,
    historyLength :: Int,
    snapshotLength :: Int,
    loneNodesWait :: [(Microseconds, Microseconds)],
    -- | Zero-indexed commands per client node.
    commands :: ClientWorkload
  }
  deriving (Eq, Show)

data ClientWorkload
  = FixedCommands (IntMap [Command])
  | CommandsUntil
      -- | Random seed
      Word64
      -- | Until this simulated time in nanoseconds
      Word64
  deriving (Eq, Show)

genScenarioInputs :: FaultInjection -> Gen ScenarioInputs
genScenarioInputs faultInjection = do
  clusterSize <- elements [1, 2, 3, 4, 5]
  numLoneNodes <- elements [0, 1]
  numClients <- elements [1, 2, 3]
  ss <- vectorOf (clusterSize + numLoneNodes) (chooseBoundedIntegral (0, 1_000_000))
  hb <- chooseBoundedIntegral (clientRetryTick, 200_000)
  -- Making the lower election timeout possibly shorter than the heartbeat timeout
  -- allows to have terms with no leaders elected
  etolb <- chooseBoundedIntegral (round $ (0.9 :: Double) * fromIntegral hb, hb * 10)
  etoub <- chooseBoundedIntegral (max etolb (round $ (1.1 :: Double) * fromIntegral hb), 2 * etolb)
  faultProb <- case faultInjection of
    FaultInjection -> vectorOf (clusterSize + numLoneNodes) (elements [0.0, 0.001, 0.01])
    NoFaultInjection -> vectorOf (clusterSize + numLoneNodes) (pure 0)

  pSeed <- chooseBoundedIntegral (0, 1_000_000)
  pProb <- case faultInjection of
    FaultInjection -> elements [0.0, 0.2]
    NoFaultInjection -> pure 0
  loneWaits <-
    vectorOf
      numLoneNodes
      ( (,)
          <$> chooseBoundedIntegral (etoub, 3 * etoub)
          <*> chooseBoundedIntegral (etoub, 3 * etoub)
      )

  clientHb <- chooseBoundedIntegral (hb, 20 * hb)
  (history, snapshot) <- case faultInjection of
    FaultInjection -> (,) <$> elements [20, 1000] <*> elements [5, 1000]
    NoFaultInjection -> pure (1000, 5)

  cmds <- replicateM numClients $ flip vectorOf (arbitrary @Command) =<< chooseBoundedIntegral (1, 50)
  pure $
    ScenarioInputs
      { heartbeatTimeout = hb,
        electionTimeoutLowerBound = etolb,
        electionTimeoutUpperBound = etoub,
        seeds = ss,
        faultProbabilities = faultProb,
        partitionSeed = pSeed,
        partitionProbability = pProb,
        numInitialClusterNodes = clusterSize,
        numInitialLoneNodes = numLoneNodes,
        numClientNodes = numClients,
        clientHeartbeat = clientHb,
        historyLength = history,
        snapshotLength = snapshot,
        loneNodesWait = loneWaits,
        commands =
          FixedCommands
            $ IntMap.fromList
            $ zip
              [0 .. numClients - 1]
              cmds
      }

genEnduranceInputs :: Config Node -> Word64 -> Gen ScenarioInputs
genEnduranceInputs config end = do
  let clusterSize = 5
      numClients = 2
      faultProb = replicate clusterSize 0.001
      pProb = 0.01

  ss <- vectorOf clusterSize (chooseBoundedIntegral (0, 1_000_000_000_000))
  pSeed <- chooseBoundedIntegral (0, 1_000_000_000)
  commandSeed <- chooseBoundedIntegral (0, 1_000_000_000)
  pure $
    ScenarioInputs
      { heartbeatTimeout = config.heartBeatTimeout,
        electionTimeoutLowerBound = fst config.electionTimeoutRange,
        electionTimeoutUpperBound = snd config.electionTimeoutRange,
        seeds = ss,
        faultProbabilities = faultProb,
        partitionSeed = pSeed,
        partitionProbability = pProb,
        numInitialClusterNodes = clusterSize,
        numInitialLoneNodes = 0,
        numClientNodes = numClients,
        clientHeartbeat = 10 * config.heartBeatTimeout,
        historyLength = 1000,
        snapshotLength = 5,
        loneNodesWait = [],
        commands = CommandsUntil commandSeed end
      }

data TestFault = TestFault deriving (Show)

instance Exception TestFault

data Server s
  = Server
  { sConfig :: Config Node,
    sSpec :: Implementation Command Watch Node Result State (IOSim s),
    sFaultInjector :: TVar (IOSim s) (Maybe (ThreadId (IOSim s))) -> IOSim s (),
    sOnCrash :: IOSim s ()
  }

runServerWithFaults :: Server s -> ClusterState Node -> IOSim s ()
runServerWithFaults server clusterState = do
  tidVar <- newTVarIO Nothing
  concurrently_
    (server.sFaultInjector tidVar)
    ( supervisor tidVar $
        runRaftServer
          server.sConfig
          clusterState
          mempty
          server.sSpec
    )
  where
    -- Restart a workload on failure, except if it returned
    -- normally.
    supervisor tidVar workload = do
      a <- async workload
      atomically $ writeTVar tidVar (Just (asyncThreadId a))
      r <- waitCatch a
      atomically $ writeTVar tidVar Nothing
      case r of
        Left _ -> do
          server.sSpec.tracer (Crashed server.sConfig.nodeId)
          server.sOnCrash
          threadDelay $ fromIntegral clientRetryTick -- simulate a restart
          supervisor tidVar workload
        Right () -> pure ()

-- | The pause before each client attempt, and the granularity in which the
-- retry budget below is spent.
clientRetryTick :: Microseconds
clientRetryTick = 10_000

-- | How long to wait for a resposne to a single request
clientRequestTimeout :: ScenarioInputs -> Microseconds
clientRequestTimeout inputs = 10 * inputs.electionTimeoutUpperBound

-- | How long the client keeps retrying one command before the scenario fails.
clientRetryBudget :: ScenarioInputs -> Microseconds
clientRetryBudget inputs = max 1_000_000 (3 * inputs.electionTimeoutUpperBound)

data MembershipDirection
  = Joining
  | Leaving
  deriving (Eq)

untilJoined,
  untilLeft ::
    AdminSession Node (IOSim s) ->
    -- | Leader if you know it, or initial contact
    Node ->
    -- | How long to wait for one admin request to be answered.
    Microseconds ->
    -- | How long to pause between attempts.
    Microseconds ->
    -- | The node whose membership should change
    Node ->
    IOSim s r ->
    IOSim s ()
untilJoined = untilMembership Joining
untilLeft = untilMembership Leaving

untilMembership ::
  forall s r.
  MembershipDirection ->
  -- | Run an admin action
  AdminSession Node (IOSim s) ->
  -- | Leader if you know it, or initial contact
  Node ->
  -- | How long to wait for one admin request to be answered.
  Microseconds ->
  -- | How long to pause between attempts.
  Microseconds ->
  -- | The node whose membership should change
  Node ->
  IOSim s r ->
  IOSim s ()
untilMembership direction adminSession initialContact requestTimeout betweenAttempts node command = do
  go 4 initialContact
  where
    attempt = timeout (fromIntegral requestTimeout)
    isDone = case direction of
      Joining -> Set.member node
      Leaving -> Set.notMember node

    go :: Int -> Node -> IOSim s ()
    go attemptsLeft contact
      | attemptsLeft <= 0 = pure ()
      | otherwise =
          attempt
            ( Admin.withRequest adminSession Admin.GetClusterConfiguration $ \req ->
                -- using a 'maxBound' timeout here because timing out is managed
                -- one level up (in 'attempt').
                -- TODO: refactor this whole thing to rely on the 'sendRequest'
                --       timeout
                Admin.sendRequest req maxBound (Just contact)
            )
            >>= \case
              -- Settled: the configuration says what we wanted it to say.
              Just (Right (ClusterConfigurationIs (Simple cluster)))
                | isDone cluster -> pure ()
              Just (Right (ClusterConfigurationIs (Simple _))) -> attempt command >> waitAndRetry contact
              _ -> waitAndRetry contact
      where
        waitAndRetry c = do
          threadDelay (fromIntegral betweenAttempts)
          go (attemptsLeft - 1) c

type Mailbox s m = IntMap (TQueue (IOSim s) m)

type TopologyConstraints s = TVar (IOSim s) (Map Node (Set Node))

data NetworkFabric s
  = NetworkFabric
  { rpcMailbox :: Mailbox s (RPC Command Node Result State),
    rpcResultsMailbox :: Mailbox s (RPCResult Node Result),
    requestsMailbox :: Mailbox s (ClientRequest Command Watch Node),
    responsesMailbox :: Mailbox s (ClientResponse Node Result),
    adminMailbox :: Mailbox s (AdminRequest Node),
    adminResponsesMailbox :: Mailbox s (AdminResponse Node),
    -- Simulating a network partition by prevent messages sent
    -- from given nodes to reach other nodes.
    --
    -- This design allows for asymmetric network partisions, since
    -- Map.fromList [A, Set.fromList [B]] means A can't send messages
    -- to B, but B  can send messages to A. Not clear if this is representative
    -- of something that is possible, but it comes for free.
    topologyConstraints :: TopologyConstraints s,
    -- | The client and server of each monitor request
    monitorRequests :: TVar (IOSim s) (Map ClientRequestId (Node, Node))
  }

data Environment s
  = Resources
  { networkFabric :: NetworkFabric s,
    logPersistence :: IntMap (TVar (IOSim s) (Map LogIndex (Term, LogEntry Command Node))),
    votePersistence :: IntMap (TVar (IOSim s) (Map Term Node)),
    termPersistence :: IntMap (TVar (IOSim s) Term),
    snapshotPersistence :: IntMap (TVar (IOSim s) (Maybe (Snapshot Node Result State))),
    commitIndexPersistence :: IntMap (TVar (IOSim s) LogIndex)
  }

newEnvironment :: Set Node -> IOSim s (Environment s)
newEnvironment nodes =
  Resources
    <$> ( NetworkFabric
            <$> newMailbox
            <*> newMailbox
            <*> newMailbox
            <*> newMailbox
            <*> newMailbox
            <*> newMailbox
            <*> newTVarIO mempty -- no contraints at first
            <*> newTVarIO mempty
        )
    <*> newPersistence mempty
    <*> newPersistence mempty
    <*> newPersistence 0
    <*> newPersistence Nothing
    <*> newPersistence 0
  where
    newMailbox =
      IntMap.fromList
        <$> traverse (\n -> (fromIntegral n,) <$> newTQueueIO) (Set.toList nodes)
    newPersistence def =
      IntMap.fromList
        <$> traverse (\n -> (fromIntegral n,) <$> newTVarIO def) (Set.toList nodes)

mkServer :: (forall a. (Show a) => a -> a) -> Environment s -> Set Node -> Int -> Int -> Microseconds -> Microseconds -> Microseconds -> Double -> Word64 -> Node -> Server s
mkServer debug resources initialCluster history snapshot hbto etolb etoub faultProb seed node =
  Server
    { sConfig =
        Config
          { nodeId = node,
            electionTimeoutRange = (etolb, etoub),
            heartBeatTimeout = hbto,
            randomSeed = seed,
            maxLogLength = Just snapshot,
            maxHistoryLength = Just history
          },
      sSpec =
        Implementation
          { persistence =
              Persistence
                { readLogEntriesFrom = readLogEntriesFromTest resources.logPersistence,
                  writeLogEntry = writeLogEntryTest resources.logPersistence,
                  truncateLogEntriesFrom = truncateLogEntriesTest resources.logPersistence,
                  readTerm = readTest resources.termPersistence,
                  writeTerm = writeTest resources.termPersistence,
                  readVotedFor = readVotedForTest resources.votePersistence,
                  writeVotedFor = writeVotedForTest resources.votePersistence,
                  readSnapshot = readTest resources.snapshotPersistence,
                  writeSnapshot = writeSnapshotTest resources.snapshotPersistence resources.logPersistence,
                  readCommitIndex = readTest resources.commitIndexPersistence,
                  writeCommitIndex = writeTest resources.commitIndexPersistence
                },
            stateMachine = step,
            stateMonitor = watch,
            networking =
              Networking
                { sendRPC = send resources.networkFabric.rpcMailbox resources.networkFabric.topologyConstraints node,
                  sendRPCResult = send resources.networkFabric.rpcResultsMailbox resources.networkFabric.topologyConstraints node,
                  sendClientResponse = send resources.networkFabric.responsesMailbox resources.networkFabric.topologyConstraints node,
                  sendAdminResponse = send resources.networkFabric.adminResponsesMailbox resources.networkFabric.topologyConstraints node,
                  receiveRPC = receive resources.networkFabric.rpcMailbox node,
                  receiveRPCResult = receive resources.networkFabric.rpcResultsMailbox node,
                  receiveClientRequests = receiveAll resources.networkFabric.requestsMailbox node,
                  receiveAdminRequest = receive resources.networkFabric.adminMailbox node
                },
            -- We debug-print events here, rather than in `checkScenario`,
            -- because `checkScenario` can fail and produce no trace.
            tracer = traceM . debug
          },
      sFaultInjector = faultInjector faultProb seed,
      -- Like a real transport, tell clients that their monitors on a crashed
      -- node will never be answered
      sOnCrash = atomically $ do
        let network = resources.networkFabric
        (lost, kept) <- Map.partition ((== node) . snd) <$> readTVar network.monitorRequests
        writeTVar network.monitorRequests kept
        for_ (Map.toList lost) $ \(reqId, (client, _)) ->
          writeTQueue
            (network.responsesMailbox IntMap.! fromIntegral client)
            (Response reqId Nothing (NotLeader (ClusterView 0 (Simple initialCluster))))
    }

faultInjector ::
  -- | Fault probability
  Double ->
  -- | Random seed
  Word64 ->
  TVar (IOSim s) (Maybe (ThreadId (IOSim s))) ->
  IOSim s ()
faultInjector faultProb seed tidVar
  | faultProb <= 0 = pure ()
  | otherwise = go (mkStdGen64 seed)
  where
    go gen = do
      -- We want to check for a fault injection every 10ms.
      -- However, it's very hard on the simulation to wait 10ms
      -- over and over.
      -- Instead, let's simulate in how many 10ms tick the next fault is,
      -- and wait that long!
      --
      -- Look up the geometric distribution
      let (u, nextGen) = runStateGen gen uniformDoublePositive01M
          ticksToWait = max 1 (ceiling (logBase (1 - faultProb) u))

      threadDelay (ticksToWait * 10_000)
      tid <- atomically $ readTVar tidVar >>= maybe retry pure
      throwTo tid TestFault
      go nextGen

data Harness s
  = Harness
  { clusterServers :: IntMap (Server s),
    loneServers :: IntMap (Server s, MVar (IOSim s) (), Microseconds, Microseconds),
    hClients :: IntMap (ClientImplementation Command Watch Node Result (IOSim s)),
    hAdminNode :: Node,
    hAdminSpec :: AdminImplementation Node (IOSim s)
  }

testHarness ::
  forall s.
  (forall a. (Show a) => a -> a) ->
  ScenarioInputs ->
  (Harness s -> IOSim s ()) ->
  IOSim s ()
testHarness
  debug
  (ScenarioInputs hb etlb etup s faultProbs pSeed pProb numClusterNodes numLoneNodes numClients clientHb history snapshot loneWaits _commands)
  withHarness = do
    resources <- newEnvironment allNodes

    let mkServer' :: Double -> Word64 -> Node -> Server s
        mkServer' = mkServer debug resources (Set.fromList (fromIntegral <$> serverNodes)) history snapshot hb etlb etup
    isDones <- replicateM numLoneNodes newEmptyMVar

    withAsync (networkPartitioner (networkFabric resources)) $ \_ ->
      withHarness
        Harness
          { clusterServers =
              IntMap.fromList $
                map (\(faultProb, serverSeed, n) -> (n, mkServer' faultProb serverSeed (fromIntegral n))) serverNodesWithMeta,
            loneServers =
              IntMap.fromList $
                zipWith
                  ( curry
                      ( \((faultProb, serverSeed, (waitBeforeJoin, waitBeforeLeave), n), isDone) ->
                          ( n,
                            ( mkServer' faultProb serverSeed (fromIntegral n),
                              isDone,
                              waitBeforeJoin,
                              waitBeforeLeave
                            )
                          )
                      )
                  )
                  loneNodesWithMeta
                  isDones,
            hClients = IntMap.fromList [(clientNode, clientSpec (networkFabric resources) (Node clientNode)) | clientNode <- clientNodes],
            hAdminNode = adminNode,
            hAdminSpec = adminSpec (networkFabric resources)
          }
    where
      allNodes =
        mconcat
          [ Set.fromList (fromIntegral <$> serverNodes),
            Set.fromList (fromIntegral <$> loneNodes),
            Set.fromList (fromIntegral <$> clientNodes),
            Set.singleton adminNode
          ]

      adminNode = -1

      serverNodes = [0 .. numClusterNodes - 1]
      serverNodesWithMeta = zip3 (take numClusterNodes faultProbs) (take numClusterNodes s) serverNodes

      loneNodes = [numClusterNodes .. numClusterNodes + numLoneNodes - 1]
      loneNodesWithMeta = zip4 (drop numClusterNodes faultProbs) (drop numClusterNodes s) loneWaits loneNodes

      -- Assuming there will never be 1M server nodes in these tests
      clientNodes =
        let start = numClusterNodes + numLoneNodes + 1
         in [start .. start + numClients - 1]

      clientSpec network clientNode =
        ClientImplementation
          { sendClientRequest = \server request -> do
              case request.requestPayload of
                RequestPayload req
                  | isMonitor req ->
                      atomically $ modifyTVar' network.monitorRequests (Map.insert request.requestId (clientNode, server))
                _ -> pure ()
              send network.requestsMailbox network.topologyConstraints clientNode server request,
            receiveClientResponse =
              receive network.responsesMailbox clientNode,
            generateClientNonce = do
              -- That's the simplest way I know how to introduce randomness in IOSim
              now <- getMonotonicTimeNSec
              pure $ Nonce now $ fromIntegral clientNode,
            clientRetryPolicy = retryPolicy,
            clientHeartbeatInterval = clientHb
          }

      adminSpec network =
        AdminImplementation
          { sendAdminRequest = send network.adminMailbox network.topologyConstraints adminNode,
            receiveAdminResponse = receive network.adminResponsesMailbox adminNode,
            generateAdminNonce = pure $ Nonce maxBound (fromIntegral adminNode),
            adminRetryPolicy = retryPolicy
          }

      -- If the retry policy is much smaller than the election timeout,
      -- we can exhaust retrying in the middle of an election.
      retryPolicy = constantDelay $ min 100_000 $ max 1_000 $ fromIntegral etlb `div` 2

      networkPartitioner network = go (mkStdGen64 pSeed)
        where
          go gen = do
            let (w, newGen) = uniformR (0, fromIntegral $ 10 * hb) gen
            threadDelay w
            let (constraintGraph, newGen') = randomGraph pProb allNodes newGen
            atomically $ writeTVar (topologyConstraints network) constraintGraph
            go newGen'

writeLogEntryTest ::
  (MonadSTM m) =>
  IntMap (TVar m (Map LogIndex (Term, LogEntry Command Node))) ->
  Node ->
  [(Term, LogIndex, LogEntry Command Node)] ->
  m ()
writeLogEntryTest storage self batch = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var ->
    atomically $
      modifyTVar'
        var
        -- Overwriting the log with new conflicting entries is important to ensure below
        (Map.fromList [(ix, (term, entry)) | (term, ix, entry) <- batch] <>)

truncateLogEntriesTest ::
  (MonadSTM m) =>
  IntMap (TVar m (Map LogIndex (Term, LogEntry Command Node))) ->
  Node ->
  LogIndex ->
  m ()
truncateLogEntriesTest storage self truncateFrom = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> atomically $ modifyTVar' var (`Map.restrictKeys` Set.fromDistinctAscList [0 .. pred truncateFrom])

readLogEntriesFromTest :: (MonadSTM m) => IntMap (TVar m (Map LogIndex (Term, LogEntry Command Node))) -> Node -> LogIndex -> m [(Term, LogIndex, LogEntry Command Node)]
readLogEntriesFromTest storage self logIndex = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> readTVarIO var <&> fmap (\(ix, (term, entry)) -> (term, ix, entry)) . Map.toAscList . Map.filterWithKey (\ix _ -> ix >= logIndex)

writeVotedForTest :: (MonadSTM m) => IntMap (TVar m (Map Term Node)) -> Node -> Term -> Maybe Node -> m ()
writeVotedForTest storage self term value = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> atomically $ modifyTVar' var (Map.alter (const value) term)

readVotedForTest :: (MonadSTM m) => IntMap (TVar m (Map Term Node)) -> Node -> Term -> m (Maybe Node)
readVotedForTest storage self term = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> Map.lookup term <$> readTVarIO var

writeTest :: (MonadSTM m) => IntMap (TVar m a) -> Node -> a -> m ()
writeTest storage self value = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> atomically $ writeTVar var value

readTest :: (MonadSTM m) => IntMap (TVar m a) -> Node -> m a
readTest storage self = case IntMap.lookup (fromIntegral self) storage of
  Nothing -> error $ "Persistence badly configured: missing node " <> show self
  Just var -> readTVarIO var

writeSnapshotTest ::
  (MonadSTM m) =>
  IntMap (TVar m (Maybe (Snapshot Node Result State))) ->
  IntMap (TVar m (Map LogIndex (Term, LogEntry Command Node))) ->
  Node ->
  Snapshot Node Result State ->
  m ()
writeSnapshotTest snapshots logs self snapshot =
  case (IntMap.lookup (fromIntegral self) snapshots, IntMap.lookup (fromIntegral self) logs) of
    (Just snapshotVar, Just logVar) -> atomically $ do
      writeTVar snapshotVar (Just snapshot)
      modifyTVar' logVar (Map.dropWhileAntitone (<= snapshot.sMetadata.smLastIncludedIndex))
    _ -> error $ "writeSnapshotTest: the impossible happened! Missing node " <> show self

send ::
  (MonadSTM m) =>
  IntMap (TQueue m a) ->
  TVar m (Map Node (Set Node)) ->
  Node ->
  Node ->
  a ->
  m ()
send mailbox networkConstraints sender receipient message =
  case IntMap.lookup (fromIntegral receipient) mailbox of
    Nothing -> error $ "Mailbox badly configured: missing node " <> show receipient
    Just queue -> atomically $ do
      constraints <- readTVar networkConstraints
      unless (Set.member receipient $ Map.findWithDefault Set.empty sender constraints) $
        writeTQueue queue message

receive :: (MonadSTM m) => IntMap (TQueue m a) -> Node -> m a
receive mailbox node =
  case IntMap.lookup (fromIntegral node) mailbox of
    Nothing -> error $ "Mailbox badly configured: missing node " <> show node
    Just queue -> atomically $ readTQueue queue

receiveAll :: (MonadSTM m) => IntMap (TQueue m a) -> Node -> m (NonEmpty a)
receiveAll mailbox node =
  case IntMap.lookup (fromIntegral node) mailbox of
    Nothing -> error $ "Mailbox badly configures: missing node " <> show node
    Just queue ->
      atomically $
        flushTQueue queue <&> nonEmpty >>= \case
          Nothing -> retry
          Just xs -> pure xs

-- Random utilities

randomGraph ::
  (RandomGen g) =>
  -- | Probability of a node being selected in this graph
  Double ->
  Set Node ->
  g ->
  (Map Node (Set Node), g)
randomGraph p nodes gen =
  go gen candidates Map.empty
  where
    candidates =
      [ (src, dst)
      | src <- Set.toList nodes,
        dst <- Set.toList nodes,
        src /= dst
      ]

    go g [] graph = (graph, g)
    go g ((src, dst) : rest) graph =
      let (r, g') = randomR (0.0, 1.0) g
          graph'
            | r < p =
                Map.insertWith Set.union src (Set.singleton dst) graph
            | otherwise =
                graph
       in go g' rest graph'

isMonitor :: ClientOperation entry monitor -> Bool
isMonitor = \case
  Apply {} -> False
  Notify {} -> True
  Watch {} -> True
