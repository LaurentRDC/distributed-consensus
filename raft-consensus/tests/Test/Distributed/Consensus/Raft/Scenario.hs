{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}

module Test.Distributed.Consensus.Raft.Scenario
  ( Scenario,
    checkScenario,
    StreamScenario,
    StreamEvent (..),
    module Control.Monitor,

    -- * Helpers
    stateRestored,
    leaderElected,
    votedFor,
    commandReceived,
    commandResponded,
    sessionRegistrationReceived,
    sessionRegistrationResponded,
    joinClusterCommandReceived,
    leaveClusterCommandReceived,
    joinedCluster,
    clusterMembershipChangeInitiated,
    clusterMembershipChangeCompleted,
    clusterMembershipChangeApplied,
    commitIndexIncreased,
    logEntryApplied,
    rpcReceived,
    rpcResultReceived,
    crashed,
    membershipSettled,
  )
where

import Control.Applicative ((<|>))
import Control.Exception (displayException)
import Control.Monad.IOSim
  ( SimEvent,
    SimEventType (EventLog),
    SimResult (..),
    Trace (..),
    traceSelectTraceEvents,
  )
import Control.Monitor
  ( Monitor,
    Predicate,
    endMonitor,
    feedMonitor,
    ppReasonsWithTrace,
    predicate,
    runMonitor,
  )
import Data.Dynamic (fromDynamic)
import Data.Foldable (toList)
import Data.Set (Set)
import qualified Data.Text as Text
import Distributed.Consensus.Raft
  ( ClientRequestId,
    ClusterConfiguration (..),
    CommandResponse,
    Event (..),
    EventContext,
    Log,
    LogEntry,
    LogIndex,
    RPC (..),
    RPCResult,
    RaftTrace (..),
    Request (..),
    SessionId,
    SessionRegistrationResponse,
    Term,
  )
import Distributed.Consensus.Raft.Admin (AdminCommand (..), RequestPayload (..))
import Distributed.Consensus.Raft.Client (ClientOperation (..))
import Test.Distributed.Consensus.Raft.Client (RaftClientTrace, StreamTrace)
import Test.StateMachine (Command, Node, Result, State, Watch)
import Test.Tasty.QuickCheck (Property, classify, counterexample, (.&&.))

type Scenario = Monitor (RaftTrace Command Watch Node Result State) ()

type StreamScenario = Monitor StreamEvent Bool

data StreamEvent
  = EntryApplied !LogIndex !Command
  | FromStream !StreamTrace
  deriving (Show)

data Observation
  = ClusterEvent !(RaftTrace Command Watch Node Result State)
  | ClientRequest !RaftClientTrace
  | ClientStream !StreamTrace

-- | Check a scenario over a 'Trace'.
--
-- This is done in a streaming fashion, so in principle 'checkScenario' can
-- run over very large traces.
checkScenario ::
  Scenario ->
  StreamScenario ->
  (acc -> RaftClientTrace -> acc) ->
  acc ->
  (acc -> Property) ->
  Trace (SimResult a) SimEvent ->
  Property
checkScenario scenario streamScenario foldClientRequests initial checkClientRequests =
  go False 0 [] scenario streamScenario initial . traceSelectTraceEvents select
  where
    select _ (EventLog dyn) =
      (ClusterEvent <$> fromDynamic dyn)
        <|> (ClientRequest <$> fromDynamic dyn)
        <|> (ClientStream <$> fromDynamic dyn)
    select _ _ = Nothing -- internal io-sim event
    go !resumed !ix !recent !monitor !stream !acc = \case
      Cons (ClientRequest request) rest -> go resumed ix recent monitor stream (foldClientRequests acc request) rest
      Cons (ClientStream streamed) rest -> case feedMonitor ix (FromStream streamed) stream of
        Left errs -> streamFailure errs
        Right stream' -> go resumed ix recent monitor stream' acc rest
      Cons (ClusterEvent ev) rest -> case feedMonitor ix ev monitor of
        Left errs -> failure ((ix, ev) : recent) errs
        Right monitor' ->
          let fed = case ev of
                LogEntryApplied _ _ logIx command -> feedMonitor ix (EntryApplied logIx command) stream
                _ -> Right stream
           in case fed of
                Left errs -> streamFailure errs
                Right stream' -> go (resumed || resumesMonitor ev) (succ ix) (keepRecent ((ix, ev) : recent)) monitor' stream' acc rest
      Nil MainReturn {} -> case endMonitor monitor of
        Left errs -> failure recent errs
        Right _ -> case endMonitor stream of
          Left errs -> streamFailure errs
          Right complete ->
            classify resumed "monitor resumed"
              $ classify complete "complete stream"
              $ counterexample "No events emitted" (ix > 0) .&&. checkClientRequests acc
      Nil (MainException _ _ exc _) -> counterexample ("Simulated exception: " <> displayException exc) False
      Nil (Deadlock {}) -> counterexample "Deadlock detected" False
      Nil Loop -> counterexample "Simulation loop" False
      Nil (InternalError msg) -> counterexample ("Internal simulation error: " <> msg) False

    resumesMonitor = \case
      EventReceived _ (EventIncomingClientRequest requests) ->
        or [True | Request _ _ _ (RequestPayload (Notify _ (Just _))) <- toList requests]
      _ -> False

    failure recent errs =
      counterexample (Text.unpack $ ppReasonsWithTrace Text.show 3 (reverse recent) errs) False

    streamFailure errs =
      counterexample (Text.unpack $ ppReasonsWithTrace Text.show 3 [] errs) False

    keepRecent evs = let kept = take 3 evs in length kept `seq` kept

stateRestored :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, Maybe Node, Log (LogEntry Command Node) Node)
stateRestored = predicate $ \case
  StateRestored ctx mVote logEntries -> Just (ctx, mVote, logEntries)
  _ -> Nothing

leaderElected :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
leaderElected = predicate $ \case
  (LeaderElected ctx) -> Just ctx
  _ -> Nothing

votedFor :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, Term, Node)
votedFor = predicate $ \case
  VotedFor ctx candidateTerm candidateNode -> Just (ctx, candidateTerm, candidateNode)
  _ -> Nothing

commandReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, ClientRequestId, Command)
commandReceived = predicate $ \case
  (CommandReceived ctx reqId _oldestOutstanding command) -> Just (ctx, reqId, command)
  _ -> Nothing

commandResponded :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, CommandResponse Result)
commandResponded = predicate $ \case
  (CommandResultResponded ctx response) -> Just (ctx, response)
  _ -> Nothing

sessionRegistrationReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, ClientRequestId, SessionId)
sessionRegistrationReceived = predicate $ \case
  (SessionRegistrationReceived ctx reqId sessionId _clientNode) -> Just (ctx, reqId, sessionId)
  _ -> Nothing

sessionRegistrationResponded :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, SessionRegistrationResponse)
sessionRegistrationResponded = predicate $ \case
  (SessionRegistrationResponded ctx response) -> Just (ctx, response)
  _ -> Nothing

joinClusterCommandReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
joinClusterCommandReceived = predicate $ \case
  (AdminRequestReceived ctx (Request _ _ _ (RequestPayload (JoinCluster _)))) -> Just ctx
  _ -> Nothing

leaveClusterCommandReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
leaveClusterCommandReceived = predicate $ \case
  (AdminRequestReceived ctx (Request _ _ _ (RequestPayload LeaveCluster))) -> Just ctx
  _ -> Nothing

joinedCluster :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
joinedCluster = predicate $ \case
  JoinedCluster ctx -> Just ctx
  _ -> Nothing

clusterMembershipChangeInitiated :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
clusterMembershipChangeInitiated = predicate $ \case
  MembershipChangeInitiated ctx -> pure ctx
  _ -> Nothing

clusterMembershipChangeCompleted :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node)
clusterMembershipChangeCompleted = predicate $ \case
  MembershipChangeCompleted ctx -> pure ctx
  _ -> Nothing

clusterMembershipChangeApplied :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, ClusterConfiguration Node)
clusterMembershipChangeApplied = predicate $ \case
  MembershipChangeApplied ctx clusterConf -> pure (ctx, clusterConf)
  _ -> Nothing

rpcReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, RPC Command Node Result State)
rpcReceived = predicate $ \case
  (EventReceived ctx (EventRPC rpc)) -> Just (ctx, rpc)
  _ -> Nothing

rpcResultReceived :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, RPCResult Node Result)
rpcResultReceived = predicate $ \case
  (EventReceived ctx (EventRPCResult resp)) -> Just (ctx, resp)
  _ -> Nothing

commitIndexIncreased :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, LogIndex)
commitIndexIncreased = predicate $ \case
  (CommitIndexIncreasedTo ctx logIndex) -> Just (ctx, logIndex)
  _ -> Nothing

logEntryApplied :: Predicate (RaftTrace Command Watch Node Result State) (EventContext Node, (Term, LogIndex, Command))
logEntryApplied = predicate $ \case
  (LogEntryApplied ctx entryTerm entryLog command) -> Just (ctx, (entryTerm, entryLog, command))
  _ -> Nothing

crashed :: Predicate (RaftTrace Command Watch Node Result State) Node
crashed = predicate $ \case
  Crashed node -> Just node
  _ -> Nothing

membershipSettled :: (Set Node -> Bool) -> Node -> Predicate (RaftTrace Command Watch Node Result State) ()
membershipSettled wanted node = predicate $ \case
  MembershipChangeApplied _ (Joint _ _) -> Just ()
  MembershipChangeApplied _ (Simple cluster) | wanted cluster -> Just ()
  MembershipChangeAlreadySettled _ node' | node' == node -> Just ()
  _ -> Nothing
