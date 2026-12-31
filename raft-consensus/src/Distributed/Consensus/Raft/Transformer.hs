{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE TupleSections #-}

{- HLINT ignore "Functor law" -}

module Distributed.Consensus.Raft.Transformer
  ( module Distributed.Consensus.Raft.Transformer.Definition,

    -- * Cluster nodes
    self,
    peers,
    clusterNodes,

    -- * Capabilities
    acceptClientRequests,
    appendLogEntries,
    applyCommittedEntries,
    applyLogEntries,
    applySnapshot,
    broadcastAppendEntries,
    broadcastForPendingReads,
    checkPreVotes,
    currentClusterView,
    currentSnapshot,
    dequeueEvent,
    enqueueEvent,
    isClusterMember,
    leaderStepDown,
    nextElectionTimeout,
    pendingClusterMembershipChanges,
    persistSnapshot,
    proposeClusterMembership,
    restoreState,
    serveReadOnlyQueries,
    setCommitIndex,
    startPreVote,
    trace,
    updateMatchIndex,
    updateTerm,
    voteFor,
    whenRole,
    currentRole,
    currentLeader,

    -- ** Messaging
    registerOutbox,
    deregisterOutbox,
    sendAdminResponse,
    sendAppendEntriesTo,
    sendClientResponse,
    sendHeartbeat,
    sendRPC,
    sendRPCConcurrently,
    sendRPCResult,

    -- ** Roles
    becomeFollower,
    becomeNonMember,
    becomeLeader,
    becomeCandidate,

    -- ** Elections
    checkElection,

    -- ** Timers
    resetHeartBeatTimer,
    resetElectionTimer,
  )
where

import Control.Concurrent.Class.MonadMVar (MonadMVar)
import Control.Concurrent.Class.MonadSTM
  ( atomically,
    check,
    isEmptyTQueue,
    modifyTVar',
    orElse,
    readTMVar,
    readTQueue,
    readTVarIO,
    stateTVar,
    writeTQueue,
  )
import Control.Monad (forM_, unless, void, when)
import Control.Monad.Class.MonadAsync (MonadAsync, async)
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadSTM (MonadSTM)
import Control.Monad.Class.MonadThrow (MonadMask)
import Control.Monad.Class.MonadTimer (MonadTimer)
import Control.Monad.Trans.Class (lift)
import Data.Foldable (fold, for_, traverse_)
import qualified Data.Foldable as Foldable
import Data.Function ((&))
import Data.Functor (($>), (<&>))
import Data.List.NonEmpty (NonEmpty)
import qualified Data.List.NonEmpty as NonEmpty
import qualified Data.Map.Strict as Map
import Data.Maybe (catMaybes, fromMaybe, mapMaybe, maybeToList)
import Data.Sequence (Seq)
import qualified Data.Sequence as Seq
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft.Domain
  ( ClusterConfiguration (..),
    ClusterView (ClusterView),
    LogIndex,
    Role (..),
    SessionId,
    Snapshot (..),
    SnapshotMetadata (..),
    StateMachineMonitor (..),
    StateMachineStep (..),
    Term,
    allNodes,
    cssLowestOutstanding,
    cssNode,
    cssResponseCache,
    hasQuorum,
    newClientSessionState,
    newSessionId,
    runStateMachineStep,
  )
import Distributed.Consensus.Raft.Domain.Admin (AdminResponse)
import Distributed.Consensus.Raft.Domain.Client (ClientOperation (..), ClientRequest, ClientRequestId (..), ClientResponse, clientRequestSessionId)
import Distributed.Consensus.Raft.History (newHistory)
import qualified Distributed.Consensus.Raft.History as History
import Distributed.Consensus.Raft.Implementation hiding (CR, sendAdminResponse, sendClientResponse, sendRPC, sendRPCResult)
import qualified Distributed.Consensus.Raft.Implementation as Impl
import Distributed.Consensus.Raft.Log (Lookup (..), logEntries)
import qualified Distributed.Consensus.Raft.Log as Log
import Distributed.Consensus.Raft.Messaging (Request (..), RequestPayload (..), Response (..), ResponsePayload (..))
import Distributed.Consensus.Raft.Messaging.Outbox
import qualified Distributed.Consensus.Raft.Messaging.Outbox as Outbox
import Distributed.Consensus.Raft.Timer (Microseconds, awaitTimer, newTimer, resetTimer)
import Distributed.Consensus.Raft.Transformer.Definition
import Lens.Micro.Platform
  ( assign,
    at,
    filtered,
    folding,
    preuse,
    preview,
    traverseOf_,
    use,
    view,
    (%=),
    (%~),
    (+=),
    (.=),
    (.~),
    (^.),
    _1,
    _3,
    _Just,
  )
import System.Random (uniformR)

-- | Node identifier
self :: (Monad m) => RaftT entry monitor node result state m node
self = view configuration <&> nodeId

-- | All nodes in the cluster, except self
peers :: (Monad m, Ord node) => RaftT entry monitor node result state m (Set node)
peers = do
  s <- self
  use clusterConfiguration <&> Set.delete s . allNodes

-- | All nodes in the cluster; both 'self' and 'peers'.
clusterNodes :: (Monad m, Ord node) => RaftT entry monitor node result state m (Set node)
clusterNodes = use clusterConfiguration <&> allNodes

-- | Returns @Nothing@ if the exit lock has been unlocked, in which case
-- the server should shut down
dequeueEvent :: (MonadMVar m, MonadAsync m) => RaftT entry monitor node result state m (Maybe (Event entry monitor node result state))
dequeueEvent = do
  queue <- view eventQueue
  lock <- view exitLock
  el <- view electionTimer
  ht <- view heartBeatTimer
  lift
    $ atomically
    $
    -- Note the priority here: exiting, elections, and timeouts are checked before
    -- any request is dequeued
    (Nothing <$ readTMVar lock)
      `orElse` (Just EventElectionTimeout <$ awaitTimer el)
      `orElse` (Just EventHeartBeatTimeout <$ awaitTimer ht)
      `orElse` (Just <$> readTQueue queue)

enqueueEvent :: (MonadSTM m) => Event entry monitor node result state -> RaftT entry monitor node result state m ()
enqueueEvent event = do
  queue <- view eventQueue
  lift $ atomically $ writeTQueue queue event

sendTo :: (Ord node, MonadAsync m) => node -> Outgoing entry node result state -> RaftT entry monitor node result state m ()
sendTo destination message = do
  view outboxes >>= lift . readTVarIO <&> Map.lookup destination >>= \case
    Just outbox -> lift (Outbox.enqueue message outbox)
    -- This is the slow path, where we don't have a prepared outbox for the destination.
    --
    -- This should basically never happen.
    -- TODO: figure out how to prevent this
    Nothing -> view implementation >>= lift . void . async . (`send` message)
  where
    send impl = \case
      OutRPC rpc -> impl.networking.sendRPC destination rpc
      OutRPCResult result -> impl.networking.sendRPCResult destination result
      OutClientResponse response -> impl.networking.sendClientResponse destination response
      OutAdminResponse response -> impl.networking.sendAdminResponse destination response

-- | Send a 'RPC' to another node.
--
-- To send a 'RPC' to multiple other nodes, concurrently, see 'sendRPCConcurrently'
sendRPC :: (MonadAsync m, Ord node) => node -> RPC entry node result state -> RaftT entry monitor node result state m ()
sendRPC node rpc = sendTo node (OutRPC rpc)

-- | Send a 'RPC' concurrently to other nodes.
--
-- To send a 'RPC' to a single node, see 'sendRPC'
sendRPCConcurrently :: (MonadAsync m, Ord node) => Set node -> RPC entry node result state -> RaftT entry monitor node result state m ()
sendRPCConcurrently nodes rpc = forM_ nodes (`sendRPC` rpc)

sendRPCResult :: (Ord node, MonadAsync m) => node -> RPCResult node result -> RaftT entry monitor node result state m ()
sendRPCResult node rpc = sendTo node (OutRPCResult rpc)

sendClientResponse :: (MonadAsync m, Ord node) => node -> ClientResponse node result -> RaftT entry monitor node result state m ()
sendClientResponse node response = sendTo node (OutClientResponse response)

sendAdminResponse :: (Ord node, MonadAsync m) => node -> AdminResponse node -> RaftT entry monitor node result state m ()
sendAdminResponse admin response = sendTo admin (OutAdminResponse response)

whenRole ::
  (Monad m) =>
  Role ->
  RaftT entry monitor node result state m () ->
  RaftT entry monitor node result state m ()
whenRole r action = do
  ourRole <- currentRole
  when (ourRole == r) action

withLeader ::
  (Monad m) =>
  ( LeaderState entry node result state ->
    -- \^ Snapshot of the leader state at the beginning of the action
    RaftT entry monitor node result state m ()
  ) ->
  RaftT entry monitor node result state m ()
withLeader action = preuse leaderState >>= traverse_ action

currentRole :: (Monad m) => RaftT entry monitor node result state m Role
currentRole = use roleState <&> role

currentLeader :: (Monad m) => RaftT entry monitor node result state m (Maybe node)
currentLeader =
  use roleState >>= \case
    LR _ -> self <&> Just
    FR follower -> pure (follower ^. followerLeader)
    CR _ -> pure Nothing
    NMR -> pure Nothing

-- | Send a heartbeat RPC concurrently to all other nodes.
--
-- This function also resets the heartbeat timer.
sendHeartbeat ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
sendHeartbeat =
  whenRole Leader $ do
    config <- view configuration
    broadcastAppendEntries
    view heartBeatTimer >>= lift . resetTimer config.heartBeatTimeout

broadcastAppendEntries :: (Ord node, MonadAsync m) => RaftT entry monitor node result state m ()
broadcastAppendEntries = do
  peers >>= traverse_ sendAppendEntriesTo
  leaderState %= \leader -> leader & readOnlySeqBroadcast .~ (leader ^. readOnlySequenceNum)

-- | Check if we should broadcast an 'AppendEntries' RPC to service
-- pending reads. This can be used to trigger a heartbeat earlier
-- than the next regularly-scheduled heartbeat.
broadcastForPendingReads :: (Ord node, MonadAsync m) => RaftT entry monitor node result state m ()
broadcastForPendingReads = withLeader $ \leader -> do
  let broadcasted = leader ^. readOnlySeqBroadcast
      latest = leader ^. readOnlySequenceNum
      roundInFlight = any ((<= broadcasted) . (^. pendingReadSequenceNum)) (leader ^. pendingReadRequests)
  when (latest > broadcasted && not roundInFlight) broadcastAppendEntries

-- | For a given destination node, look up which of the entries
-- in our log should be replicated, and send an appropriate 'AppendEntries' RPC.
sendAppendEntriesTo :: (Ord node, MonadAsync m) => node -> RaftT entry monitor node result state m ()
sendAppendEntriesTo destination = withLeader $ \leader -> do
  entries <- use commandLog
  ( case leader ^. followerProgress . at destination of
      Nothing -> pure $ Just (0, initialTerm)
      Just follower ->
        let previousLogIndex = pred (follower ^. nextIndex)
         in case entries Log.!? previousLogIndex of
              Found (!prevTerm, _, _) -> pure $ Just (previousLogIndex, prevTerm)
              NotFound -> pure $ Just (0, initialTerm)
              -- The follower's next index is "lost" in the snapshot;
              -- we can't specify entries to append. A snapshot will have
              -- to be installed
              LogIndexInSnapshot (SnapshotMetadata lastSnapshotIndex lastSnapshotTerm)
                | previousLogIndex == lastSnapshotIndex -> pure $ Just (lastSnapshotIndex, lastSnapshotTerm)
                | otherwise -> pure Nothing
    )
    >>= \case
      Just (previousLogIndex, previousLogTerm) -> do
        let toBeReplicated = Seq.drop (fromIntegral $ Log.relativeIndex entries previousLogIndex) (logEntries entries)
        -- We send 'AppendEntries' event if 'toBeReplicated'
        -- is empty, as this serves as a heartbeat mechanism
        ( AppendEntries
            <$> use term
            <*> (view configuration <&> nodeId)
            <*> pure previousLogIndex
            <*> pure previousLogTerm
            <*> pure (((,) <$> view _1 <*> view _3) <$> toBeReplicated)
            <*> use commitIndex
            <*> pure (leader ^. readOnlySequenceNum)
          )
          >>= sendRPC destination . AE

        -- Advanding 'nextIndex' optimistically is an excellent performance optimization.
        -- If the follower is known to be up-to-date ('replicating'), then we can assume
        -- it's still live.
        leaderState
          . followerProgress
          . at destination
          . _Just
          . filtered (view replicating)
          . nextIndex
          .= succ (Log.lastLogIndex entries)
      Nothing ->
        ( InstallSnapshot
            <$> use term
            <*> (view configuration <&> nodeId)
            <*> currentSnapshot
        )
          >>= sendRPC destination . IS

applyEntry ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m,
    MonadFork m,
    MonadMask m
  ) =>
  Term ->
  LogIndex ->
  LogEntry entry node ->
  RaftT
    entry
    monitor
    node
    result
    state
    m
    (Seq (ApplyResponse node result))
applyEntry
  entryTerm
  entryIndex
  ( LogEntryCommand
      ( Command
          reqId@(ClientRequestId sessId seqNum)
          oldestOutstanding
          entry
        )
    ) = do
    sm <- view implementation <&> stateMachine
    currState <- use internalState
    session <- use (clientSessions . at sessId)
    let cache = maybe mempty (view cssResponseCache) session
        lowCutoff = maybe 0 (view cssLowestOutstanding) session
        newLowCutoff = max lowCutoff oldestOutstanding
    (mResult, newCache, newState, applied) <-
      case sm entry of
        Read runRead -> pure (Just $ runRead currState, cache, currState, False)
        Transition runWrite ->
          case Map.lookup seqNum cache of
            -- This is where idempotency kicks in. In case this session / sequence number is already in our
            -- cache, then we should NOT apply this state transformation again
            Just cachedResult -> pure (Just cachedResult, cache, currState, False)
            -- The check below exists so that an old duplicated request, whose cache has already been purged,
            -- doesn't get re-applied
            Nothing | seqNum < lowCutoff -> pure (Nothing, cache, currState, False)
            Nothing -> do
              let (newState, result) = runWrite currState

              trace (\ctx -> LogEntryApplied ctx entryTerm entryIndex entry)
              pure (Just result, Map.insert seqNum result cache, newState, True)

    ms <- preuse (leaderState . pendingMonitors) <&> fold
    let monitorNotifs =
          Map.mapMaybeWithKey
            ( \rid (PendingMonitor client scannedUpTo runMonitor lifecycle) ->
                let payload result = case lifecycle of
                      OneShot -> ResponsePayload result
                      Stream -> StreamPayload (Just scannedUpTo) entryIndex (Just result)
                 in -- A resumed monitor may be ahead of us, in case the leader has just changed
                    if applied && entryIndex > scannedUpTo
                      then (\result -> MonitorResponse client (payload result) rid) <$> runMonitor entry newState
                      else Nothing
            )
            ms
        -- One-shot monitors are done once triggered, while streams remain
        -- until cancelled, or until the session is evicted
        advance pending _ = case pending ^. pendingMonitorLifecycle of
          OneShot -> Nothing
          Stream -> Just (pending & pendingMonitorUpTo .~ entryIndex)
    leaderState . pendingMonitors %= \pending -> Map.differenceWith advance pending monitorNotifs
    for_ (Map.keys monitorNotifs) $ \rid -> trace (\ctx -> MonitorTriggered ctx rid entryIndex)

    -- We update the internal state in one step since this is in the hot loop.
    -- This increases maximum throughput in benchmarks by ~7-10%
    get >>= \st ->
      put $!
        st
          & internalState .~ newState
          & stateHistory %~ (if applied then History.record entryIndex entry else id)
          & clientSessions
            . at sessId
            . _Just
            %~ ( (cssLowestOutstanding .~ newLowCutoff)
                   . ( cssResponseCache
                         .~ Map.dropWhileAntitone (< oldestOutstanding) newCache
                     )
               )

    pure $
      (Impl.CR . (`CommandResponse` reqId) <$> Seq.fromList (maybeToList mResult))
        <> (MR <$> Seq.fromList (Map.elems monitorNotifs))
applyEntry _entryTerm _entryIndex (LogEntryCommand (Command (ClientRegistrationId {}) _ _)) =
  -- This should be impossible!
  pure mempty
applyEntry _entryTerm _entryIndex (LogEntrySessionRegistered reqId sessionId clientNode) = do
  -- Recall that there's a deterministic function between the client-supplied 'Nonce'
  -- and 'SessionId'. Hence, we can check for a duplicate registered session by checking
  -- for an existing 'SessionId'!
  alreadyRegistered <- use clientSessions <&> Map.member sessionId

  unless alreadyRegistered $ do
    clientSessions %= Map.insert sessionId (newClientSessionState clientNode)
    registerOutbox clientNode
    st <- view sessionTimers
    r <- currentRole
    lift $ do
      t <- newTimer
      atomically (modifyTVar' st (Map.insert sessionId t))
      -- Session timers should only be managed by leaders
      when (r == Leader) $ resetTimer 60_000_000 t

    trace (`ClientSessionRegistered` sessionId)
  pure $ Seq.singleton $ SRR (SessionRegistrationResponse sessionId reqId)
applyEntry _entryTerm _entryIndex (LogEntrySessionExpired sessionId) = do
  -- If a session exists for the node that has this session ID, deregister the outbox
  use clientSessions >>= traverseOf_ (at sessionId . folding (preview (_Just . cssNode))) deregisterOutbox

  evictSession sessionId
  trace (`ClientSessionExpired` sessionId)
  pure mempty
applyEntry _entryTerm _entryIndex LogEntryLeaderChange = pure mempty
applyEntry _entryTerm entryIndex (LogEntryMembershipChange clusterConf) = do
  setClusterMembership entryIndex clusterConf
  case clusterConf of
    Simple {} -> trace MembershipChangeCompleted $> mempty
    Joint {} -> pure mempty

evictSession :: (MonadSTM m) => SessionId -> RaftT entry monitor node result state m ()
evictSession sessId = do
  clientSessions
    %= Map.delete
      sessId

  view
    sessionTimers
    >>= \timers -> lift $ atomically $ modifyTVar' timers (Map.delete sessId)

  leaderState
    . pendingReadRequests
    %= Map.filterWithKey
      (\reqId _ -> clientRequestSessionId reqId /= Just sessId)

  leaderState
    . pendingMonitors
    %= Map.filterWithKey
      (\reqId _ -> clientRequestSessionId reqId /= Just sessId)

-- | Updates the commit index. Returns 'True' if some log entries can be applied,
-- and 'False' otherwise.
updateCommitIndex :: (Ord node, Monad m) => RaftT entry monitor node result state m Bool
updateCommitIndex = preuse leaderState >>= maybe (pure False) advance
  where
    advance leader = do
      commitIndex' <- use commitIndex
      entries <- use commandLog
      ourTerm <- use term
      let durable = leader ^. durableIndex
          matchIndices = view matchIndex <$> leader ^. followerProgress
      s <- self
      clusterConf <- use clusterConfiguration

      let -- Note that 'matchIndices' do not include the leader,
          -- so we take the leader into account by inserting it
          -- with the other match indices at its 'durableIndex'
          allMatchIndices = Map.insert s durable matchIndices

          candidates =
            takeWhile (> commitIndex')
              $ Set.toDescList
              $ Set.fromList
              $ map (min (Log.lastLogIndex entries)) (Map.elems allMatchIndices)

          hasQuorumAt ix =
            hasQuorum clusterConf (Map.keysSet (Map.filter (>= ix) allMatchIndices))

          isFromOurTerm ix = case entries Log.!? ix of
            Found (entryTerm, _, _) -> entryTerm == ourTerm
            _ -> False

      case Foldable.find hasQuorumAt candidates of
        Just ix | isFromOurTerm ix -> do
          setCommitIndex ix
          trace (`CommitIndexIncreasedTo` ix)
          pure True
        _ -> pure False

setCommitIndex :: (Monad m) => LogIndex -> RaftT entry monitor node result state m ()
setCommitIndex ix = do
  impl <- view implementation
  s <- self
  commitIndex .= ix
  lift $ impl.persistence.writeCommitIndex s ix

-- | Set the current vote, both in the internal state
-- but also in persisted state.
--
-- This function doesn't emit any RPCs
voteFor :: (Monad m) => Maybe node -> RaftT entry monitor node result state m ()
voteFor mNode = do
  impl <- view implementation
  s <- self
  t <- use term
  lift $ impl.persistence.writeVotedFor s t mNode
  votedFor .= mNode
  traverse_ (\n -> trace (\ctx -> VotedFor ctx t n)) mNode

-- | Update the commit index, and apply log entries if there are
-- any log entries that /can/ be applied.
applyLogEntries :: (Ord node, MonadMVar m, MonadAsync m, MonadMask m, MonadFork m, MonadTimer m) => RaftT entry monitor node result state m ()
applyLogEntries = do
  isTimeToCommit <- updateCommitIndex
  when isTimeToCommit applyCommittedEntries

applyCommittedEntries :: (Ord node, MonadMVar m, MonadAsync m, MonadMask m, MonadFork m, MonadTimer m) => RaftT entry monitor node result state m ()
applyCommittedEntries = do
  lastAppliedIndex <- use lastApplied
  currentCommitIndex <- use commitIndex
  when (lastAppliedIndex < currentCommitIndex) $ do
    entries <- use commandLog
    let unAppliedEntries =
          entries
            & (`Log.keepEntriesUpTo` currentCommitIndex)
            & logEntries
            & Seq.drop (fromIntegral (Log.relativeIndex entries lastAppliedIndex))

    lastApplied .= currentCommitIndex
    trace (`LastAppliedIndexIncreasedTo` currentCommitIndex)

    confBefore <- use clusterConfiguration
    results <-
      mapM (\(t, ix, e) -> applyEntry t ix e) unAppliedEntries <&> fold

    whenRole Leader $ do
      leaderId <- self

      cv <- currentClusterView
      let resultsByReqId =
            results
              & concatMap
                ( \case
                    Impl.CR (CommandResponse result reqId) -> [(reqId, NonEmpty.singleton (ResponsePayload result))]
                    -- Monitors aren't in 'currentClientRequests'; they're notified below
                    MR _ -> []
                    SRR (SessionRegistrationResponse sessId reqId) -> [(reqId, NonEmpty.singleton (SessionRegistered sessId cv))]
                )
              & Map.fromListWith (<>)
              & Map.map NonEmpty.reverse -- Necessary because 'fromListWith' reverses order of applied commands
      for_ (Map.toList resultsByReqId) $ \(reqId, responses) ->
        preuse (leaderState . currentClientRequests . at reqId . _Just)
          >>= \case
            Nothing -> pure () -- TODO: isn't this unexpected?
            Just requester -> do
              for_ responses $ \response -> do
                sendClientResponse
                  requester
                  ( Response
                      { responseRequestId = reqId,
                        responseClusterLeader = Just leaderId,
                        responsePayload = response
                      }
                  )

                case response of
                  ResponsePayload r -> trace (`CommandResultResponded` CommandResponse r reqId)
                  SessionRegistered sessId _ -> trace (`SessionRegistrationResponded` SessionRegistrationResponse sessId reqId)
                  _ -> pure () -- TODO: trace non-command responses
              leaderState . currentClientRequests %= Map.delete reqId

      for_ results $ \case
        MR (MonitorResponse client payload reqId) -> sendMonitorResponse client reqId payload
        _ -> pure ()

    view configuration <&> maxLogLength >>= \case
      Nothing -> pure ()
      Just maxLog -> do
        entries' <- use commandLog
        when
          (Seq.length (logEntries entries') > maxLog)
          (currentSnapshot >>= persistSnapshot)

    view configuration <&> maxHistoryLength >>= \case
      -- TODO: technically if 'maxHistoryLength' is Nothing, we shouldn't keep
      -- a history at all. It's simplest just to continuously truncate it for now
      Nothing -> use internalState >>= assign stateHistory . newHistory currentCommitIndex
      Just maxHist -> do
        sm <- view implementation <&> stateMachine
        let step st entry = fst (runStateMachineStep (sm entry) st)
        stateHistory %= History.trim step maxHist

    -- If cluster configuration has changed, then the quorum
    -- threshold may be different. Let's try to apply log entries
    -- and unify the cluster membership
    whenRole Leader $ do
      reconfigured <- use clusterConfiguration <&> (/= confBefore)
      when reconfigured applyLogEntries
      unifyCluster

  -- Since the last applied index could have been updated,
  -- we might be able to serve some read-only requests
  serveReadOnlyQueries

nextElectionTimeout :: (Monad m) => RaftT entry monitor node result state m Microseconds
nextElectionTimeout = do
  gen <- use randomGen
  (lowerBound, upperBound) <- view configuration <&> electionTimeoutRange
  let (timeout, nextGen) = uniformR (lowerBound, upperBound) gen
  randomGen .= nextGen
  pure timeout

trace :: (Monad m) => (EventContext node -> RaftTrace entry monitor node result state) -> RaftT entry monitor node result state m ()
trace makeTrace = do
  eventCtx <- EventContext <$> use term <*> self
  impl <- view implementation
  lift $ tracer impl (makeTrace eventCtx)

-- | Update the internal term state, returning the previous and new 'Term's.
--
-- If the update function returns the current term, this function does nothing.
updateTerm :: (Monad m) => (Term -> Term) -> RaftT entry monitor node result state m (Term, Term)
updateTerm update = do
  currTerm <- use term
  s <- self
  let newTerm = update currTerm

  when (newTerm > currTerm) $ do
    impl <- view implementation

    lift $ impl.persistence.writeTerm s newTerm
    term .= newTerm
  pure (currTerm, newTerm)

updateMatchIndex ::
  (Ord node, Monad m) =>
  node -> LogIndex -> RaftT entry monitor node result state m ()
updateMatchIndex responder ackedIndex =
  leaderState . followerProgress . at responder %= \mProgress ->
    let progress = fromMaybe (newFollowerProgress 0) mProgress
        newMatch = max ackedIndex (progress ^. matchIndex)
     in Just
          ( progress
              & matchIndex .~ newMatch
              & nextIndex %~ max (succ newMatch)
              & replicating .~ True
          )

-- | Set up a callback for a client request
--
-- Non-command requests (e.g. heartbeats) are handled here,
-- such that the length of the output may not match the length of the input
acceptClientRequests ::
  (MonadMVar m, MonadAsync m, MonadTimer m, Ord node) =>
  -- | Client node
  NonEmpty (ClientRequest entry monitor node) ->
  RaftT entry monitor node result state m [LogEntry entry node]
acceptClientRequests requests = do
  -- The term is part of the request ID. Our internal counter is volatile and
  -- restarts from zero whenever we boot, so without the term an entry stamped
  -- by an earlier leader could collide with one of ours, and we would answer
  -- the client with the result of that older command. See 'RequestId'.
  ourTerm <- use term
  ci <- use commitIndex
  sm <- view implementation <&> stateMachine
  toMonitor <- view implementation <&> stateMonitor
  s <- self
  forMaybeM requests $ \(Request clientReqId clientId lowestOutstandingSeqNum payload) -> do
    case payload of
      RegisterSession nonce -> do
        leaderState . currentClientRequests %= Map.insert clientReqId clientId
        let sessionId = newSessionId nonce
        pure $ Just $ LogEntrySessionRegistered clientReqId sessionId clientId
      Heartbeat -> do
        for_ (clientRequestSessionId clientReqId) $ \sessionId -> do
          st <- view sessionTimers
          cv <- currentClusterView
          lift $
            readTVarIO st
              <&> Map.lookup sessionId
              >>= traverse_ (resetTimer 60_000_000)

          -- Let the client know how far its monitors have progressed, such
          -- that it can resume them if we fail
          appliedIx <- use lastApplied
          monitors <- preuse (leaderState . pendingMonitors) <&> fold
          let progress =
                Map.fromList
                  [ (seqNum, max appliedIx (pending ^. pendingMonitorUpTo))
                  | (ClientRequestId sid seqNum, pending) <- Map.toList monitors,
                    sid == sessionId
                  ]

          sendClientResponse
            clientId
            (Response clientReqId (Just s) (HeartbeatEcho cv progress))

          for_ (Map.toList monitors) $ \(rid, pending) ->
            when (clientRequestSessionId rid == Just sessionId && pending ^. pendingMonitorLifecycle == Stream) $ do
              let upTo = pending ^. pendingMonitorUpTo
              leaderState . pendingMonitors %= Map.adjust (pendingMonitorUpTo .~ max appliedIx upTo) rid
              sendMonitorResponse clientId rid (StreamPayload (Just upTo) (max appliedIx upTo) Nothing)
        pure Nothing
      RequestPayload (Apply entry) -> do
        case sm entry of
          -- Read-only requests don't go to the log, and so
          -- we need to persist more information about them.
          Read runRead -> do
            leaderState %= \leader ->
              let rseq = succ (leader ^. readOnlySequenceNum)
                  pendingRead =
                    PendingRead
                      { _pendingReadTerm = ourTerm,
                        _pendingReadLogIndex = ci,
                        _pendingReadClient = clientId,
                        _pendingReadLeaderAcknowledgedBy = Set.singleton s,
                        _pendingReadProjection = runRead,
                        _pendingReadSequenceNum = rseq
                      }
               in leader
                    & readOnlySequenceNum .~ rseq
                    & pendingReadRequests %~ Map.insert clientReqId pendingRead
            trace (\ctx -> ReadOnlyQueryQueued ctx ci entry)
          Transition {} -> leaderState . currentClientRequests %= Map.insert clientReqId clientId
        pure $ Just $ LogEntryCommand $ Command clientReqId lowestOutstandingSeqNum entry
      RequestPayload (Notify monitor mUpTo) -> do
        let StateMachineMonitor {onRegistration, onStateTransition} = toMonitor monitor
        appliedIx <- use lastApplied

        let synchronize scannedUpTo = \case
              Just result -> notifyMonitor clientId clientReqId result
              Nothing -> do
                leaderState
                  . pendingMonitors
                  %= Map.insert clientReqId (PendingMonitor clientId scannedUpTo onStateTransition OneShot)
                sendMonitorResponse clientId clientReqId (MonitorPending scannedUpTo)
                trace (\ctx -> MonitorRegistered ctx clientReqId scannedUpTo)

        case mUpTo of
          -- What the client is waiting for may have happened before it asked.
          --
          -- This relies on messages from a client being received in order. A
          -- delayed first attempt, received after an attempt which resumes the
          -- monitor, would only check the current state and could answer the
          -- client despite an earlier transition having triggered the monitor.
          Nothing -> use internalState >>= synchronize appliedIx . onRegistration
          Just scannedUpTo -> do
            history <- use stateHistory
            let step st entry = fst (runStateMachineStep (sm entry) st)
            case History.replayAfter step scannedUpTo history of
              Nothing -> sendMonitorResponse clientId clientReqId MonitorHistoryLost
              Just transitions ->
                -- Recall that 'Notify' is one-shot; therefore, we replay the state only up to
                -- the first call to `onStateTransition` that returns `Just ...`
                case mapMaybe (\(ix, entry, st) -> (ix,) <$> onStateTransition entry st) transitions of
                  (ix, result) : _ -> do
                    trace (\ctx -> MonitorTriggered ctx clientReqId ix)
                    notifyMonitor clientId clientReqId result
                  [] -> synchronize (max scannedUpTo appliedIx) Nothing
        pure Nothing
      RequestPayload (Watch monitor mUpTo) -> do
        let StateMachineMonitor {onRegistration, onStateTransition} = toMonitor monitor
        appliedIx <- use lastApplied

        items <- case mUpTo of
          Nothing -> use internalState <&> \st -> Just [(Nothing, appliedIx, onRegistration st)]
          Just scannedUpTo -> do
            history <- use stateHistory
            let step st entry = fst (runStateMachineStep (sm entry) st)
            pure $
              History.replayAfter step scannedUpTo history <&> \transitions ->
                let (indices, results) =
                      unzip [(ix, result) | (ix, entry, st) <- transitions, Just result <- [onStateTransition entry st]]
                 in zip3
                      (map Just (scannedUpTo : indices))
                      (indices <> [max scannedUpTo appliedIx])
                      (map Just results <> [Nothing])

        case items of
          Nothing -> sendMonitorResponse clientId clientReqId MonitorHistoryLost
          Just replayed -> do
            let seenUpTo = maybe appliedIx (max appliedIx) mUpTo
            leaderState
              . pendingMonitors
              %= Map.insert clientReqId (PendingMonitor clientId seenUpTo onStateTransition Stream)
            trace (\ctx -> MonitorRegistered ctx clientReqId seenUpTo)
            for_ replayed $ \(previous, ix, result) -> do
              for_ result $ \_ -> trace (\ctx -> MonitorTriggered ctx clientReqId ix)
              sendMonitorResponse clientId clientReqId (StreamPayload previous ix result)

        pure Nothing
      CancelMonitor -> do
        leaderState . pendingMonitors %= Map.delete clientReqId
        pure Nothing
  where
    forMaybeM xs f = fmap catMaybes (mapM f (NonEmpty.toList xs))

notifyMonitor ::
  (Ord node, MonadAsync m) =>
  node -> ClientRequestId -> result -> RaftT entry monitor node result state m ()
notifyMonitor client reqId result = sendMonitorResponse client reqId (ResponsePayload result)

sendMonitorResponse ::
  (Ord node, MonadAsync m) =>
  node -> ClientRequestId -> ResponsePayload node result -> RaftT entry monitor node result state m ()
sendMonitorResponse client reqId payload = do
  leaderId <- self
  sendClientResponse
    client
    ( Response
        { responseRequestId = reqId,
          responseClusterLeader = Just leaderId,
          responsePayload = payload
        }
    )

currentSnapshot :: (Monad m) => RaftT entry monitor node result state m (Snapshot node result state)
currentSnapshot = do
  lastAppliedIndex <- use lastApplied
  entries <- use commandLog
  ourTerm <- use term

  -- The snapshot stands in for the log up to and including 'lastAppliedIndex',
  -- so its term has to be the term of the entry /at/ that index, not the term we
  -- happen to be in now. Those differ whenever we snapshot in a later term than
  -- the entries we are compacting, and getting it wrong wedges a follower for
  -- good: it installs the snapshot, the leader then sends 'AppendEntries' with
  -- the real term for that index, the consistency check against the snapshot
  -- metadata fails, the leader backs up into the snapshot and installs it
  -- again, forever.
  let lastAppliedTerm = case entries Log.!? lastAppliedIndex of
        Found (entryTerm, _, _) -> entryTerm
        -- Already compacted into our own snapshot, whose metadata knows the term.
        LogIndexInSnapshot (SnapshotMetadata _ snapshotTerm) -> snapshotTerm
        -- Cannot happen: 'lastApplied' never runs past the log.
        NotFound -> ourTerm

  Snapshot (SnapshotMetadata lastAppliedIndex lastAppliedTerm)
    <$> use internalState
    <*> use clientSessions
    <*> use clusterConfiguration

currentClusterView :: (Monad m) => RaftT entry monitor node reesult state m (ClusterView node)
currentClusterView =
  ClusterView
    <$> use latestClusterConfiguration
    <*> use clusterConfiguration

-- | Serialize the snapshot in a separate thread.
--
-- An event will be emitted to run `applySnapshot`.
--
-- If a snapshot is currently being serialized, 'persistSnapshot' does nothing. This means
-- that if the node is currently snapshotting because its log is too long, and then
-- a leader sends 'InstallSnapshot', the leader's 'InstallSnapshot' may be ignored.
-- This isn't wrong, but will result in the leader potentially re-sending an 'InstallSnapshot'
-- RPC again soon.
persistSnapshot :: (MonadAsync m) => Snapshot node result state -> RaftT entry monitor node result state m ()
persistSnapshot snapshot = do
  inprogress <- use snapshotInProgress
  currentSnapshotIndex <- use commandLog <&> smLastIncludedIndex . Log.lSnapshotMetadata

  -- We guard persisting snapshot, since we could be appending to the log a lot,
  -- in which case we might notice that the log is too long just as often,
  -- resulting in a cascade of snapshotting.
  --
  -- Also, we don't want to overwrite a more recent snapshot, from e.g. a delayed 'InstallSnapshot' RPC,
  -- hence the guard on the last included index.
  if inprogress || smLastIncludedIndex (sMetadata snapshot) <= currentSnapshotIndex
    then pure ()
    else do
      snapshotInProgress .= True

      s <- self
      impl <- view implementation
      queue <- view eventQueue

      void $ lift $ async $ do
        impl.persistence.writeSnapshot s snapshot
        atomically $
          writeTQueue
            queue
            (EventSnapshotPersisted snapshot)

-- | Whether we are in the configuration we are currently using.
isClusterMember :: (Ord node, Monad m) => RaftT entry monitor node result state m Bool
isClusterMember = do
  s <- self
  use clusterConfiguration <&> Set.member s . allNodes

-- | Check if any of the pending read only queries
-- can be served. If they can, serve them!
serveReadOnlyQueries :: (Ord node, MonadAsync m) => RaftT entry monitor node result state m ()
serveReadOnlyQueries = withLeader $ \leader -> do
  clusterConf <- use clusterConfiguration
  appIx <- use lastApplied
  ourTerm <- use term
  leaderId <- self
  entries <- use commandLog

  let appliedInOurTerm = case entries Log.!? appIx of
        Found (t, _, _) -> t == ourTerm
        LogIndexInSnapshot (SnapshotMetadata _ t) -> t == ourTerm
        NotFound -> False

      canBeServed pendingRead =
        (pendingRead ^. pendingReadTerm == ourTerm)
          && appliedInOurTerm
          && (pendingRead ^. pendingReadLogIndex <= appIx)
          && hasQuorum clusterConf (pendingRead ^. pendingReadLeaderAcknowledgedBy)

  let (ready, notReady) = Map.partition canBeServed (leader ^. pendingReadRequests)

  st <- use internalState
  for_ (Map.toList ready) $ \(reqId, request) -> do
    let result = request ^. pendingReadProjection $ st
    sendClientResponse
      (request ^. pendingReadClient)
      ( Response
          { responseRequestId = reqId,
            responseClusterLeader = Just leaderId,
            responsePayload = ResponsePayload result
          }
      )

    trace (`CommandResultResponded` CommandResponse result reqId)

  leaderState . pendingReadRequests .= notReady

-- | Apply a snapshot to the internal state.
--
-- This can be used by any node on itself, or
-- as part of the 'InstallSnapshot' remote procedure call.
applySnapshot ::
  (Monad m) =>
  Snapshot node result state ->
  RaftT entry monitor node result state m ()
applySnapshot (Snapshot meta st sessions cluster) = do
  snapshotInProgress .= False
  let snapshotIndex = meta.smLastIncludedIndex
  alreadyApplied <- use lastApplied <&> (>= snapshotIndex)
  -- Log.applySnapshot is a no-op if the incoming snapshot doesn't
  -- advance the log
  lastIndexBefore <- use commandLog <&> Log.lastLogIndex
  commandLog %= Log.applySnapshot meta

  -- A snapshot may change the last log index (either truncating
  -- the log or fast-forwarding it), leading to the last log index
  -- jumping around
  lastIndexAfter <- use commandLog <&> Log.lastLogIndex
  when (lastIndexAfter /= lastIndexBefore) $
    trace (`LastLogIndexChangedTo` lastIndexAfter)

  -- If the snapshot shortens the log, the log entries that have an index larger
  -- than the snapshot /may/ disagree with the history that includes the snapshot.
  -- The safe thing to do is to truncate the log to what the snapshot says
  when (lastIndexAfter < lastIndexBefore) $ do
    impl <- view implementation
    s <- self
    lift $ impl.persistence.truncateLogEntriesFrom s (succ lastIndexAfter)

  unless alreadyApplied $ do
    internalState .= st
    stateHistory .= newHistory snapshotIndex st
    clusterConfiguration .= cluster
    clientSessions .= sessions

    -- Commit index should never decrease
    use commitIndex >>= \cix -> when (snapshotIndex > cix) (setCommitIndex snapshotIndex)
    lastApplied %= max meta.smLastIncludedIndex

  trace (`SnapshotApplied` meta)

-- | Apply one or more entries to the log, from the leader's point of view
appendLogEntries ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m
  ) =>
  NonEmpty (Term, LogEntry entry node) ->
  RaftT entry monitor node result state m ()
appendLogEntries entries = do
  writeQueue <- view persistenceQueue
  ourTerm <- use term
  startingLogIndex <- use commandLog <&> Log.lastLogIndex
  commandLog %= (`Log.extend` Seq.fromList (NonEmpty.toList entries))

  let batchToWrite =
        zipWith
          (curry (\(ix, (t, entry)) -> (t, ix, entry)))
          [succ startingLogIndex ..]
          (NonEmpty.toList entries)

  lift
    $ atomically
    $ writeTQueue writeQueue
    $ PersistenceBatch
      ourTerm
      ( startingLogIndex
          + fromIntegral
            (length entries)
      )
      batchToWrite

  for_ batchToWrite $ \(t, ix, entry) ->
    trace (\ctx -> LogEntryAppended ctx t ix entry)

  -- It's important to emit this event because a new leader may have its
  -- log index jump. Without having visibility into this jump,
  -- it's hard to check that the commit index is always <= the last log index
  use commandLog <&> Log.lastLogIndex >>= trace . flip LastLogIndexChangedTo

  whenRole Leader broadcastAppendEntries

restoreState ::
  ( MonadMVar m,
    MonadAsync m,
    Ord node,
    MonadMask m,
    MonadFork m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
restoreState = do
  impl <- view implementation
  s <- self

  (persistedTerm, persistedVote, mPersistedSnapshot, persistedCommit) <-
    lift $ do
      t <- impl.persistence.readTerm s
      (t,,,)
        <$> impl.persistence.readVotedFor s t
        <*> impl.persistence.readSnapshot s
        <*> impl.persistence.readCommitIndex s

  term .= persistedTerm
  votedFor .= persistedVote

  let snapshotIndex = maybe 0 (smLastIncludedIndex . sMetadata) mPersistedSnapshot

  entries <- lift $ Seq.fromList <$> impl.persistence.readLogEntriesFrom s (succ snapshotIndex)

  let restoredLog = Log.buildLog entries (sMetadata <$> mPersistedSnapshot)
  commandLog .= restoredLog
  -- Not persisting the commit index on purpose here,
  -- since we're restoring from persisted state
  commitIndex .= min persistedCommit (Log.lastLogIndex restoredLog)
  traverse_ applySnapshot mPersistedSnapshot

  trace
    ( \ctx ->
        StateRestored
          ctx
          persistedVote
          restoredLog
    )

  restoredCommit <- use commitIndex
  when (restoredCommit > 0) $ do
    trace (`LastLogIndexChangedTo` Log.lastLogIndex restoredLog)
    trace (`CommitIndexIncreasedTo` restoredCommit)

  applyCommittedEntries

-- | Is a cluster membership change ongoing?
pendingClusterMembershipChanges :: (Monad m) => RaftT entry monitor node result state m Bool
pendingClusterMembershipChanges =
  (>) <$> use pendingConfigurationIndex <*> use lastApplied

-- | Set the cluster membership configuration, updating
-- the rest of the state as well.
setClusterMembership ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadFork m,
    MonadMask m
  ) =>
  LogIndex ->
  ClusterConfiguration node ->
  RaftT entry monitor node result state m ()
setClusterMembership entryIndex clusterConf = do
  clusterConfiguration .= clusterConf
  latestClusterConfiguration .= entryIndex

  let cluster = allNodes clusterConf
  boxes <- view outboxes
  (regNodes, deregNodes) <-
    lift (readTVarIO boxes) <&> Map.keysSet <&> \currentNodesWithOutboxes ->
      ( cluster `Set.difference` currentNodesWithOutboxes,
        currentNodesWithOutboxes `Set.difference` cluster
      )

  traverse_ registerOutbox regNodes
  traverse_ deregisterOutbox deregNodes

  trace (`MembershipChangeApplied` clusterConf)
  whenRole Leader $ do
    s <- self
    ps <- peers
    lastIx <- use commandLog <&> Log.lastLogIndex
    -- Pre-emptively prepare state for new membership
    leaderState . followerProgress %= \m -> Map.fromSet (\p -> Map.findWithDefault (newFollowerProgress (succ lastIx)) p m) ps
    unless (s `Set.member` allNodes clusterConf) becomeNonMember

proposeClusterMembership ::
  ( MonadMVar m,
    MonadAsync m,
    Ord node
  ) =>
  ClusterConfiguration node -> RaftT entry monitor node result state m ()
proposeClusterMembership clusterConf = do
  use commandLog <&> succ . Log.lastLogIndex >>= assign pendingConfigurationIndex
  ourTerm <- use term
  appendLogEntries (NonEmpty.singleton (ourTerm, LogEntryMembershipChange clusterConf))

-- | If the cluster is currently in a joint configuration, unify the
-- membership to be in a simple configuration. Otherwise, do nothing.
unifyCluster :: (MonadMVar m, MonadAsync m, Ord node) => RaftT entry monitor node result state m ()
unifyCluster = do
  pending <- pendingClusterMembershipChanges
  use clusterConfiguration >>= \case
    Joint _ after | not pending -> proposeClusterMembership (Simple after)
    _ -> pure ()

registerOutbox :: (Ord node, MonadAsync m, MonadFork m, MonadMask m) => node -> RaftT entry monitor node result state m ()
registerOutbox clientNode = do
  boxes <- view outboxes
  lift (readTVarIO boxes) <&> Map.lookup clientNode >>= \case
    Just _ -> pure ()
    Nothing -> do
      impl <- view implementation
      lift $ do
        box <- Outbox.newOutbox impl clientNode
        atomically (modifyTVar' boxes (Map.insert clientNode box))

deregisterOutbox :: (Ord node, MonadAsync m) => node -> RaftT entry monitor node result state m ()
deregisterOutbox clientNode = do
  boxes <- view outboxes
  lift
    ( atomically $
        stateTVar
          boxes
          ( \bx ->
              -- TODO: In containers 0.8.1, use Data.Map.Strict.pop
              Map.lookup clientNode bx
                & maybe
                  (Nothing, bx)
                  (\b -> (Just b, Map.delete clientNode bx))
          )
    )
    -- Closing the outbox, rather than cancelling, lets the inner messaging thread send out
    -- all of the last messages it holds. Garbage collection will then collect the box since
    -- nothing will point to it
    >>= traverse_ (lift . Outbox.close)

becomeLeader ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
becomeLeader = do
  lastIx <- use commandLog <&> Log.lastLogIndex
  progress <- peers <&> Map.fromSet (const (newFollowerProgress (lastIx + 1)))
  roleState .= LR (newLeaderState progress lastIx)

  trace LeaderElected

  -- In order to serve read-only queries, there needs to be at least
  -- one entry committed in this term (see Raft paper, section 8)
  ourTerm <- use term
  appendLogEntries (NonEmpty.singleton (ourTerm, LogEntryLeaderChange))

  -- cluster configuration could be ongoing, started under a different leader
  use clusterConfiguration >>= \case
    Simple _ -> pure ()
    Joint _before after ->
      appendLogEntries (NonEmpty.singleton (ourTerm, LogEntryMembershipChange (Simple after)))

  sendHeartbeat -- Note that 'sendHeartbeat' will also reset the heartbeat timer

-- | Reply to clients that the leader is stepping down. This function does nothing
-- if the role isn't 'Leader'
leaderStepDown :: (MonadAsync m, Ord node) => Maybe node -> RaftT entry monitor node result state m ()
leaderStepDown mNewLeader = withLeader $ \leader -> do
  -- Wait for writes to complete
  persistQueue <- view persistenceQueue
  lift $ atomically $ isEmptyTQueue persistQueue >>= check

  cv <- currentClusterView
  for_ (Map.toList (leader ^. currentClientRequests)) $ \(reqId, requester) -> do
    sendClientResponse requester (Response reqId mNewLeader (NotLeader cv))

  leaderState . currentClientRequests .= mempty

  for_ (Map.toList (leader ^. pendingReadRequests)) $ \(reqId, request) -> do
    sendClientResponse
      (request ^. pendingReadClient)
      (Response reqId mNewLeader (NotLeader cv))

  leaderState . pendingReadRequests .= mempty

  for_ (Map.toList (leader ^. pendingMonitors)) $ \(reqId, monitor) -> do
    sendClientResponse
      (monitor ^. pendingMonitorClient)
      (Response reqId mNewLeader (NotLeader cv))

  leaderState . pendingMonitors .= mempty

becomeFollower ::
  ( MonadMVar m,
    MonadAsync m,
    MonadTimer m,
    Ord node
  ) =>
  -- | Leader if known
  Maybe node ->
  RaftT entry monitor node result state m ()
becomeFollower mLeaderNodeId = do
  leaderStepDown mLeaderNodeId
  resetHeartBeatTimer
  resetElectionTimer
  use roleState >>= \case
    FR follower ->
      roleState .= FR (follower & followerLeader .~ mLeaderNodeId)
    _ -> do
      trace BecameFollower
      roleState .= FR (newFollowerState mLeaderNodeId)

becomeCandidate ::
  ( Ord node,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
becomeCandidate = do
  trace BecameCandidate
  s <- self
  roleState .= CR (CandidateState (Set.singleton s))

  term += 1
  w <- view implementation <&> writeTerm . persistence
  thisTerm <- use term
  lift (w s thisTerm)

  voteFor (Just s)

  resetElectionTimer

  checkElection -- there might only be a single node in the cluster
  r <- currentRole
  when (r == Candidate) $ do
    currentTerm <- use term
    (lastLogTerm, lastLogIx) <- use commandLog <&> Log.lastLogInfo
    let rpc =
          RV $
            RequestVote
              { rvCandidateTerm = currentTerm,
                rvCandidateNode = s,
                rvCandidateLastLogEntryIndex = lastLogIx,
                rvCandidateLastLogEntryTerm = lastLogTerm,
                rvPreVote = False
              }
    peers >>= (`sendRPCConcurrently` rpc)

-- | Start a pre-vote by asking peers whether they /would/ vote for us, without incrementing our term.
-- See issue #37
startPreVote ::
  ( Ord node,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
startPreVote = do
  s <- self
  let ownVote = Set.singleton s
  whenRole Follower $
    roleState .= FR (FollowerState Nothing ownVote)
  resetElectionTimer
  checkPreVotes ownVote
  r <- currentRole
  when (r == Follower) $ do
    nextTerm <- use term <&> (+ 1)
    (lastLogTerm, lastLogIx) <- use commandLog <&> Log.lastLogInfo
    peers
      >>= ( `sendRPCConcurrently`
              RV
                RequestVote
                  { rvCandidateTerm = nextTerm,
                    rvCandidateNode = s,
                    rvCandidateLastLogEntryIndex = lastLogIx,
                    rvCandidateLastLogEntryTerm = lastLogTerm,
                    rvPreVote = True
                  }
          )

checkPreVotes ::
  ( Ord node,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  -- | Pre-votes received so far
  Set node ->
  RaftT entry monitor node result state m ()
checkPreVotes preVotes = do
  q <- hasQuorum <$> use clusterConfiguration <*> pure preVotes
  when q becomeCandidate

checkElection ::
  ( Ord node,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
checkElection =
  use roleState >>= \case
    CR candidate -> do
      q <- hasQuorum <$> use clusterConfiguration <*> pure (candidate ^. candidateVotes)
      when q becomeLeader
    _ -> pure ()

becomeNonMember ::
  (MonadMVar m, MonadAsync m, Ord node) =>
  RaftT entry monitor node result state m ()
becomeNonMember = do
  r <- currentRole
  leaderStepDown Nothing
  unless (r == NonMember) $ do
    trace BecameNonMember
    roleState .= NMR

resetHeartBeatTimer ::
  ( MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
resetHeartBeatTimer = do
  config <- view configuration
  view heartBeatTimer >>= lift . resetTimer config.heartBeatTimeout

resetElectionTimer ::
  ( MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
resetElectionTimer = do
  electionTimeout <- nextElectionTimeout
  view electionTimer >>= lift . resetTimer electionTimeout
