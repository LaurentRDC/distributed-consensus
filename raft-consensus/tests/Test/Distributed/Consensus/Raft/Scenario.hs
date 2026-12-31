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
import Data.Dynamic (Typeable, fromDynamic)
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
import Test.StateMachine (Watch)
import Test.Tasty.QuickCheck (Property, classify, counterexample, (.&&.))

type Scenario entry node result state =
  Monitor (RaftTrace entry Watch node result state) ()

type StreamScenario entry result =
  Monitor (StreamEvent entry result) Bool

data StreamEvent entry result
  = EntryApplied !LogIndex !entry
  | FromStream !(StreamTrace result)
  deriving (Show)

data Observation entry node result state
  = ClusterEvent !(RaftTrace entry Watch node result state)
  | ClientRequest !(RaftClientTrace entry node result)
  | ClientStream !(StreamTrace result)

-- | Check a scenario over a 'Trace'.
--
-- This is done in a streaming fashion, so in principle 'checkScenario' can
-- run over very large traces.
checkScenario ::
  forall entry node result state acc a.
  ( Show entry,
    Show result,
    Show node,
    Show state,
    Typeable entry,
    Typeable result,
    Typeable node,
    Typeable state
  ) =>
  Scenario entry node result state ->
  StreamScenario entry result ->
  (acc -> RaftClientTrace entry node result -> acc) ->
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
                LogEntryApplied _ _ logIx entry -> feedMonitor ix (EntryApplied logIx entry) stream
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

stateRestored :: Predicate (RaftTrace entry monitor node result state) (EventContext node, Maybe node, Log (LogEntry entry node) node)
stateRestored = predicate $ \case
  StateRestored ctx mVote logEntries -> Just (ctx, mVote, logEntries)
  _ -> Nothing

leaderElected :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
leaderElected = predicate $ \case
  (LeaderElected ctx) -> Just ctx
  _ -> Nothing

votedFor :: Predicate (RaftTrace entry monitor node result state) (EventContext node, Term, node)
votedFor = predicate $ \case
  VotedFor ctx candidateTerm candidateNode -> Just (ctx, candidateTerm, candidateNode)
  _ -> Nothing

commandReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node, ClientRequestId, entry)
commandReceived = predicate $ \case
  (CommandReceived ctx reqId _oldestOutstanding entry) -> Just (ctx, reqId, entry)
  _ -> Nothing

commandResponded :: Predicate (RaftTrace entry monitor node result state) (EventContext node, CommandResponse result)
commandResponded = predicate $ \case
  (CommandResultResponded ctx response) -> Just (ctx, response)
  _ -> Nothing

sessionRegistrationReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node, ClientRequestId, SessionId)
sessionRegistrationReceived = predicate $ \case
  (SessionRegistrationReceived ctx reqId sessionId _clientNode) -> Just (ctx, reqId, sessionId)
  _ -> Nothing

sessionRegistrationResponded :: Predicate (RaftTrace entry monitor node result state) (EventContext node, SessionRegistrationResponse)
sessionRegistrationResponded = predicate $ \case
  (SessionRegistrationResponded ctx response) -> Just (ctx, response)
  _ -> Nothing

joinClusterCommandReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
joinClusterCommandReceived = predicate $ \case
  (AdminRequestReceived ctx (Request _ _ _ (RequestPayload (JoinCluster _)))) -> Just ctx
  _ -> Nothing

leaveClusterCommandReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
leaveClusterCommandReceived = predicate $ \case
  (AdminRequestReceived ctx (Request _ _ _ (RequestPayload LeaveCluster))) -> Just ctx
  _ -> Nothing

joinedCluster :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
joinedCluster = predicate $ \case
  JoinedCluster ctx -> Just ctx
  _ -> Nothing

clusterMembershipChangeInitiated :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
clusterMembershipChangeInitiated = predicate $ \case
  MembershipChangeInitiated ctx -> pure ctx
  _ -> Nothing

clusterMembershipChangeCompleted :: Predicate (RaftTrace entry monitor node result state) (EventContext node)
clusterMembershipChangeCompleted = predicate $ \case
  MembershipChangeCompleted ctx -> pure ctx
  _ -> Nothing

clusterMembershipChangeApplied :: Predicate (RaftTrace entry monitor node result state) (EventContext node, ClusterConfiguration node)
clusterMembershipChangeApplied = predicate $ \case
  MembershipChangeApplied ctx clusterConf -> pure (ctx, clusterConf)
  _ -> Nothing

rpcReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node, RPC entry node result state)
rpcReceived = predicate $ \case
  (EventReceived ctx (EventRPC rpc)) -> Just (ctx, rpc)
  _ -> Nothing

rpcResultReceived :: Predicate (RaftTrace entry monitor node result state) (EventContext node, RPCResult node result)
rpcResultReceived = predicate $ \case
  (EventReceived ctx (EventRPCResult resp)) -> Just (ctx, resp)
  _ -> Nothing

commitIndexIncreased :: Predicate (RaftTrace entry monitor node result state) (EventContext node, LogIndex)
commitIndexIncreased = predicate $ \case
  (CommitIndexIncreasedTo ctx logIndex) -> Just (ctx, logIndex)
  _ -> Nothing

logEntryApplied :: Predicate (RaftTrace entry monitor node result state) (EventContext node, (Term, LogIndex, entry))
logEntryApplied = predicate $ \case
  (LogEntryApplied ctx entryTerm entryLog entry) -> Just (ctx, (entryTerm, entryLog, entry))
  _ -> Nothing

crashed :: Predicate (RaftTrace entry monitor node result state) node
crashed = predicate $ \case
  Crashed node -> Just node
  _ -> Nothing

membershipSettled :: (Eq node) => (Set node -> Bool) -> node -> Predicate (RaftTrace entry monitor node result state) ()
membershipSettled wanted node = predicate $ \case
  MembershipChangeApplied _ (Joint _ _) -> Just ()
  MembershipChangeApplied _ (Simple cluster) | wanted cluster -> Just ()
  MembershipChangeAlreadySettled _ node' | node' == node -> Just ()
  _ -> Nothing
