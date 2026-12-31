{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}

module Distributed.Consensus.Raft.Algorithm
  ( server,
  )
where

import Control.Concurrent.Class.MonadMVar (MonadMVar)
import Control.Concurrent.Class.MonadSTM
  ( atomically,
    flushTQueue,
    readTQueue,
    readTVar,
    readTVarIO,
    retry,
    tryPeekTQueue,
    tryPutTMVar,
    writeTQueue,
  )
import Control.Monad (forever, join, unless, void, when)
import Control.Monad.Class.MonadAsync (MonadAsync, link, withAsync)
import Control.Monad.Class.MonadFork (MonadFork, labelThisThread)
import Control.Monad.Class.MonadThrow (MonadMask, finally)
import Control.Monad.Class.MonadTimer (MonadTimer)
import Control.Monad.Trans.Class (lift)
import qualified Control.Monad.Trans.RWS.CPS as RWS
import Data.Bool (bool)
import Data.Foldable (for_, toList, traverse_)
import Data.Function ((&))
import Data.Functor ((<&>))
import Data.List.NonEmpty (NonEmpty)
import qualified Data.List.NonEmpty as NonEmpty
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, isJust)
import Data.Semigroup (sconcat)
import qualified Data.Sequence as Seq
import qualified Data.Set as Set
import qualified Distributed.Consensus.Raft.Admin as Admin
import Distributed.Consensus.Raft.Domain
  ( ClusterConfiguration (..),
    Nonce (..),
    Role (..),
    SessionId (SessionId),
    Snapshot (..),
    SnapshotMetadata (..),
    StateMachineStep (..),
    Term,
    allNodes,
  )
import Distributed.Consensus.Raft.Domain.Admin (AdminCommand (..), AdminRequest)
import Distributed.Consensus.Raft.Domain.Client (ClientRequest)
import Distributed.Consensus.Raft.Implementation
  ( AppendEntries (..),
    AppendEntriesResult (..),
    ClusterMembershipError (..),
    ClusterMembershipRequest (..),
    ClusterMembershipResult (..),
    Command (..),
    Event (..),
    Implementation (..),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    LogEntry (..),
    Networking (..),
    RPC (..),
    RPCResult (..),
    RaftTrace (..),
    RequestVote (..),
    RequestVoteResult (..),
  )
import qualified Distributed.Consensus.Raft.Implementation as Impl
import Distributed.Consensus.Raft.Log (Lookup (..), lastLogIndex, (!?))
import qualified Distributed.Consensus.Raft.Log as Log
import Distributed.Consensus.Raft.Messaging (Request (..), RequestPayload (..), Response (..), ResponsePayload (..))
import qualified Distributed.Consensus.Raft.Messaging.Outbox as Outbox
import Distributed.Consensus.Raft.Timer (isRunning, pollTimer)
import Distributed.Consensus.Raft.Transformer
  ( Config (..),
    PersistenceBatch (..),
    RaftT,
    acceptClientRequests,
    appendLogEntries,
    applyCommittedEntries,
    applyLogEntries,
    applySnapshot,
    becomeCandidate,
    becomeFollower,
    broadcastForPendingReads,
    candidateVotes,
    checkElection,
    checkPreVotes,
    clusterConfiguration,
    commandLog,
    commitIndex,
    configuration,
    currentClusterView,
    currentLeader,
    currentRole,
    currentSnapshot,
    dequeueEvent,
    durableIndex,
    electionTimer,
    enqueueEvent,
    eventQueue,
    exitLock,
    followerPreVotes,
    followerProgress,
    implementation,
    isClusterMember,
    leaderState,
    leaderStepDown,
    matchIndex,
    newFollowerProgress,
    nextIndex,
    outboxes,
    pendingClusterMembershipChanges,
    pendingReadLeaderAcknowledgedBy,
    pendingReadRequests,
    pendingReadSequenceNum,
    persistSnapshot,
    persistenceQueue,
    proposeClusterMembership,
    registerOutbox,
    replicating,
    resetElectionTimer,
    resetHeartBeatTimer,
    restoreState,
    roleState,
    self,
    sendAppendEntriesTo,
    serveReadOnlyQueries,
    sessionTimers,
    setCommitIndex,
    startPreVote,
    term,
    trace,
    updateMatchIndex,
    updateTerm,
    voteFor,
    votedFor,
    whenRole,
  )
import qualified Distributed.Consensus.Raft.Transformer as Transformer
import Distributed.Consensus.Raft.Transformer.Definition (RoleState (..))
import Lens.Micro.Platform (at, filtered, preuse, traversed, use, view, (%=), (%~), (.=), (.~), (^.))

server ::
  ( Ord node,
    MonadMask m,
    MonadFork m,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  RaftT entry monitor node result state m ()
server = do
  impl <- view implementation
  queue <- view eventQueue
  writeQueue <- view persistenceQueue
  sessions <- view sessionTimers
  boxes <- view outboxes

  s <- self
  env <- RWS.ask
  st <- RWS.get

  let withAsyncLinked outer inner =
        withAsync outer (\tid -> link tid >> inner)

  lift
    $ withAsyncLinked (sessionsManager sessions queue)
    $ withAsyncLinked (receiveRPCsThread impl queue)
    $ withAsyncLinked (receiveRPCResultsThread impl queue)
    $ withAsyncLinked (receiveClientRequestsThread impl queue)
    $ withAsyncLinked (receiveAdminRequestsThread impl queue)
    $ withAsyncLinked (persistenceThread s impl queue writeQueue)
    $ (fst <$> RWS.evalRWST serverMain env st)
      `finally` cancelOutboxes boxes
  where
    serverMain = do
      restoreState

      use clusterConfiguration <&> allNodes >>= traverse_ registerOutbox

      -- NonMembers don't participate in elections, but also don't hold elections
      -- for themselves. This prevents a NonMember from electing itself as the leader
      -- of its own trivial cluster
      r <- currentRole
      unless (r == NonMember) $ do
        resetHeartBeatTimer
        resetElectionTimer

      let loop = do
            dequeueEvent >>= \case
              Nothing -> pure () -- shutdown
              Just ev -> do
                trace (`EventReceived` ev)
                handleEvent ev
                loop

      loop

      trace GracefulShutdown

    receiveRPCsThread impl queue = do
      labelThisThread "receiceRPCs"
      let recv = impl.networking.receiveRPC
      forever $
        recv
          >>= atomically . writeTQueue queue . EventRPC
    receiveRPCResultsThread impl queue = do
      labelThisThread "receiceRPCResults"
      let recv = impl.networking.receiveRPCResult
      forever $
        recv >>= atomically . writeTQueue queue . EventRPCResult
    receiveClientRequestsThread impl queue = do
      labelThisThread "receiceClientRequests"
      let recv = impl.networking.receiveClientRequests
      forever $ recv >>= atomically . writeTQueue queue . EventIncomingClientRequest
    receiveAdminRequestsThread impl queue = do
      labelThisThread "receiveAdminRequests"
      let recv = impl.networking.receiveAdminRequest
      forever $
        recv >>= atomically . writeTQueue queue . EventAdminRequest
    persistenceThread node impl queue writeQueue = do
      labelThisThread "persistence"
      let write = impl.persistence.writeLogEntry node
      forever $ do
        PersistenceBatch t lastLogIx entries <-
          atomically
            -- I don't know how much this is expected to happen, but in case
            -- multiple writes are queued up, we batch them into a group commit
            (flushTQueue writeQueue <&> NonEmpty.nonEmpty >>= maybe retry pure)
            <&> sconcat

        void $ write entries
        atomically $ writeTQueue queue (EventLogPersisted t lastLogIx)

    sessionsManager timers queue =
      forever
        $ atomically
        $ awaitAnyTimer >>= writeTQueue queue . EventSessionExpired
      where
        -- I also tried to combine `foldr` with `orElse` which should work,
        -- but resulted in extremely poor performance for a large
        -- number of sessions
        awaitAnyTimer = readTVar timers >>= go . Map.toList
          where
            go [] = retry
            go ((sessId, timer) : rest) =
              pollTimer timer >>= bool (go rest) (pure sessId)

    cancelOutboxes boxes =
      readTVarIO boxes >>= traverse_ Outbox.cancel . Map.elems

handleEvent ::
  ( Ord node,
    MonadMask m,
    MonadFork m,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  Event entry monitor node result state -> RaftT entry monitor node result state m ()
handleEvent EventElectionTimeout = do
  r <- currentRole
  member <- isClusterMember
  when (member && r /= Leader) $ do
    when (r == Candidate) $ do
      trace SplitElection
      becomeCandidate
    unless (r == Candidate) $ do
      trace ElectionTriggered
      startPreVote
handleEvent EventHeartBeatTimeout = Transformer.sendHeartbeat
handleEvent (EventIncomingClientRequest requests) = do
  -- There may be other client requests queued up. We can increase throughput by flushing them all
  queue <- view eventQueue
  let go =
        tryPeekTQueue queue >>= \case
          Just (EventIncomingClientRequest !otherRequests) -> readTQueue queue *> ((otherRequests :) <$> go)
          _ -> pure []

  queued <- lift (atomically go)
  -- The main loop dequeues only one event at a time. Since we're pre-fetching others,
  -- we need to also trace them
  for_ queued $ \rs -> trace (`EventReceived` EventIncomingClientRequest rs)
  handleClientRequest (NonEmpty.appendList requests (concatMap NonEmpty.toList queued))
handleEvent (EventRPC (RV requestVote)) = handleRequestVote requestVote
handleEvent (EventRPC (AE appendEntries)) = do
  -- In high-pressure scenarios, 'AppendEntries' RPCs may queue up, just like client
  -- requests -- a perfect opportunity for batching!
  queue <- view eventQueue
  let go acc =
        tryPeekTQueue queue >>= \case
          Just (EventRPC (AE next)) | Just merged <- mergeAppendEntries acc next -> readTQueue queue *> go merged
          _ -> pure acc

  lift (atomically (go appendEntries)) >>= handleAppendEntries
handleEvent (EventRPC (IS installSnapshot)) = handleInstallSnapshot installSnapshot
handleEvent (EventRPC (CM clusterMembershipRequest)) = handleClusterMembershipRequest clusterMembershipRequest
handleEvent (EventRPCResult (RVR requestVoteResult)) = handleRequestVoteResult requestVoteResult
handleEvent (EventRPCResult (AER appendEntriesResult)) = handleAppendEntriesResult appendEntriesResult
handleEvent (EventRPCResult (ISR installSnapshotResult)) = handleInstallSnapshotResult installSnapshotResult
handleEvent (EventRPCResult (CMR clusterMembershipResult)) = handleClusterMembershipResult clusterMembershipResult
handleEvent (EventAdminRequest adminCommand) = handleAdminRequest adminCommand
handleEvent (EventSnapshotPersisted snapshot) = applySnapshot snapshot
handleEvent (EventLogPersisted t ix) = whenRole Leader $ do
  ourTerm <- use term
  when (t == ourTerm) $ do
    leaderState . durableIndex %= max ix
    applyLogEntries
handleEvent (EventSessionExpired sessId) = whenRole Leader $ do
  ourTerm <- use term
  appendLogEntries (NonEmpty.singleton (ourTerm, LogEntrySessionExpired sessId))

handleClientRequest ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  NonEmpty (ClientRequest entry monitor node) -> RaftT entry monitor node result state m ()
handleClientRequest requests = do
  mLeaderId <- currentLeader
  let respondNotLeader = do
        cv <- currentClusterView
        for_ requests $ \(Request reqId clientId _ _) ->
          Transformer.sendClientResponse clientId (Response reqId mLeaderId (NotLeader cv))

  currentRole >>= \case
    NonMember -> respondNotLeader
    Candidate -> respondNotLeader
    Follower -> respondNotLeader
    Leader -> do
      entries <- acceptClientRequests requests

      -- TODO: trace in separate thread?
      for_ entries $ \case
        LogEntryCommand (Command rid oldestOutstanding entry) ->
          trace (\ctx -> CommandReceived ctx rid oldestOutstanding entry)
        LogEntrySessionRegistered rid sessId clientNode ->
          trace (\ctx -> SessionRegistrationReceived ctx rid sessId clientNode)
        _ -> pure ()

      -- Special case: if this leader is the only node in the cluster,
      -- we can service read-only request immediately
      serveReadOnlyQueries

      -- Not all commands need to be appended to the log
      sm <- view implementation <&> stateMachine
      let isNotReadOnly (LogEntryCommand (Command _ _ entry)) = case sm entry of
            Read _ -> False
            Transition _ -> True
          isNotReadOnly _ = True

      ourTerm <- use term
      traverse_
        (appendLogEntries . fmap (ourTerm,))
        (NonEmpty.nonEmpty $ filter isNotReadOnly entries)

      broadcastForPendingReads

mergeAppendEntries ::
  (Eq node) =>
  AppendEntries entry node ->
  AppendEntries entry node ->
  Maybe (AppendEntries entry node)
mergeAppendEntries first second
  | first.aeLeaderTerm == second.aeLeaderTerm,
    first.aeLeaderNode == second.aeLeaderNode,
    second.aePreviousLogIndex == first.aePreviousLogIndex + fromIntegral (Seq.length first.aeEntries),
    second.aePreviousLogTerm == lastTerm =
      Just
        second
          { aePreviousLogIndex = first.aePreviousLogIndex,
            aePreviousLogTerm = first.aePreviousLogTerm,
            aeEntries = first.aeEntries <> second.aeEntries,
            aeCommitIndex = max first.aeCommitIndex second.aeCommitIndex
          }
  | otherwise = Nothing
  where
    lastTerm = case Seq.viewr first.aeEntries of
      Seq.EmptyR -> first.aePreviousLogTerm
      _ Seq.:> (t, _) -> t

handleAppendEntries ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadMask m,
    MonadFork m,
    MonadTimer m
  ) =>
  AppendEntries entry node ->
  RaftT entry monitor node result state m ()
handleAppendEntries (AppendEntries leaderTerm leaderNode prevLogIndex previousLogTerm newEntries leaderCommitIndex leaderReadOnlySeqNum) = do
  termComparison <- handleTermNumber leaderTerm
  when (termComparison /= LT) (becomeFollower (Just leaderNode))

  ourRole <- currentRole
  -- It's quite important for non-followers to append entries
  -- since any node can be thrust into the leader role
  -- due to a leader crash
  unless (ourRole == Leader) $ do
    when (termComparison == EQ || termComparison == GT) resetElectionTimer

    -- Consistency check
    entries <- use commandLog
    let (SnapshotMetadata lastIncludedIndex lastIncludedTerm) = Log.lSnapshotMetadata entries
        logIsConsistent =
          (prevLogIndex >= lastIncludedIndex)
            && case entries !? prevLogIndex of
              NotFound -> prevLogIndex == 0 && previousLogTerm == lastIncludedTerm
              LogIndexInSnapshot _ ->
                -- By snapshot construction, indices
                prevLogIndex == lastIncludedIndex && previousLogTerm == lastIncludedTerm
              Found (!entryTerm, _, _) -> entryTerm == previousLogTerm

    ourTerm <- use term
    s <- self
    if leaderTerm < ourTerm || not logIsConsistent
      then do
        let inSnapshot = leaderTerm >= ourTerm && prevLogIndex < lastIncludedIndex
            ourLastIndex
              | inSnapshot = lastIncludedIndex
              | otherwise = Log.lastLogIndex entries
        Transformer.sendRPCResult
          leaderNode
          ( AER
              ( AppendEntriesResult
                  { aerCurrentTerm = ourTerm,
                    aerNode = s,
                    -- We can speed up node recovery by considering that a log entry
                    -- that's in our snapshot has been appended, from the point-of-view
                    -- of the leader
                    aerMatch = inSnapshot,
                    aerNewEntryLogIndex = ourLastIndex,
                    aerPrevLogIndex = prevLogIndex,
                    aerReadOnlySeqNum = leaderReadOnlySeqNum
                  }
              )
          )
      else do
        -- TODO: unify the logic below with
        --       appendLogEntries
        impl <- view implementation
        (firstNewIndex, entriesToAppend) <- case Log.reconcile entries prevLogIndex newEntries of
          Log.Coherent appendFrom toAppend -> pure (appendFrom, toAppend)
          Log.Incoherent truncateFrom toAppend -> do
            commandLog %= (`Log.keepEntriesUpTo` pred truncateFrom)
            lift $ impl.persistence.truncateLogEntriesFrom s truncateFrom
            pure (truncateFrom, toAppend)

        -- It's a little awkward to have to determine the log indices
        -- of new entries before they're assigned.
        -- Not clear if there's a better way to do this,
        -- given that persistence must happen first
        let batchToWrite = zipWith (\ix (t, e) -> (t, ix, e)) [firstNewIndex ..] (toList entriesToAppend)
        unless (null batchToWrite)
          $
          -- Note that the content of 'batchToWrite' may override
          -- previously-persisted records. 'writeLogEntry' should
          -- support that
          lift
          $
          -- Note that the content of 'batchToWrite' may override
          -- previously-persisted records. 'writeLogEntry' should
          -- support that
          impl.persistence.writeLogEntry s batchToWrite
        for_ batchToWrite $ \(t, ix, entry) ->
          trace (\ctx -> LogEntryAppended ctx t ix entry)

        commandLog %= (`Log.extend` entriesToAppend)

        newLastEntry <- use commandLog <&> Log.lastLogIndex
        trace (`LastLogIndexChangedTo` newLastEntry)

        let lastVerifiedIndex = prevLogIndex + fromIntegral (length newEntries)

        Transformer.sendRPCResult
          leaderNode
          ( AER
              ( AppendEntriesResult
                  { aerCurrentTerm = ourTerm,
                    aerNode = s,
                    aerMatch = True,
                    aerNewEntryLogIndex = lastVerifiedIndex,
                    aerPrevLogIndex = prevLogIndex,
                    aerReadOnlySeqNum = leaderReadOnlySeqNum
                  }
              )
          )
        ourCommitIndex <- use commitIndex
        let newCommitIndex = min leaderCommitIndex lastVerifiedIndex
        when (newCommitIndex > ourCommitIndex) $ do
          setCommitIndex newCommitIndex
          trace (`CommitIndexIncreasedTo` newCommitIndex)
          -- A follower takes the commit index from the leader; it must not
          -- try to re-derive it from match indices, which it doesn't track.
          applyCommittedEntries

handleAppendEntriesResult ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadMask m,
    MonadFork m,
    MonadTimer m
  ) =>
  AppendEntriesResult node result ->
  RaftT entry monitor node result state m ()
handleAppendEntriesResult (AppendEntriesResult responderTerm responderNode responderSuccess responderLogIndex responderPrevIndex responderReadOnlySeqNum) = do
  termComp <- handleTermNumber responderTerm
  ourRole <- currentRole
  when (ourRole == Leader && termComp == EQ) $
    if responderSuccess
      then do
        updateMatchIndex responderNode responderLogIndex

        leaderState
          . pendingReadRequests
          . traversed
          -- Only if the responder is responding to a recent-enough 'ReadOnlySequenceNum'
          -- should the responder count in the quorum for a read-only request.
          --
          -- This prevents, for example, a heartbeat that was already in-flight when a read-only
          -- query was received from counting
          . filtered ((<= responderReadOnlySeqNum) . view pendingReadSequenceNum)
          . pendingReadLeaderAcknowledgedBy
          %= Set.insert responderNode

        serveReadOnlyQueries
        broadcastForPendingReads

        applyLogEntries
      else do
        lastIx <- use commandLog <&> lastLogIndex
        -- Note that it's possible for a responder to not be known (we don't have its key
        -- in `followerProgress`) due to in-flight cluster configuration changes. This is why
        -- we have a fallback value (`fromMaybe`)
        follower <-
          preuse (leaderState . followerProgress . at responderNode)
            <&> fromMaybe (newFollowerProgress (succ lastIx)) . join

        -- The 'AppendEntries' RPC that led to this response may have been stale.
        -- If this is the case, we should ignore the result
        let isStale
              | follower ^. replicating = responderPrevIndex <= follower ^. matchIndex
              | otherwise = responderPrevIndex /= pred (follower ^. nextIndex)

        unless isStale $ do
          let backedOff =
                max
                  (succ (follower ^. matchIndex))
                  ( min
                      responderPrevIndex
                      (succ responderLogIndex)
                  )
          leaderState . followerProgress . at responderNode .= Just (follower & nextIndex .~ backedOff & replicating .~ False)
          when (backedOff < follower ^. nextIndex) $
            sendAppendEntriesTo responderNode

-- | How to handle a term provided by another node. If this term
-- is larger than ours, this means that we must clear some state from
-- the previous term, and possibly transition to a new role.
--
-- Returns the comparison between the incoming term and our term before this function ran.
-- Therefore, a return value of 'GT' means that the term provided as input was larger than
-- our term.
handleTermNumber ::
  ( MonadMVar m,
    MonadAsync m,
    MonadTimer m,
    Ord node
  ) =>
  Term -> RaftT entry monitor node result state m Ordering
handleTermNumber newTerm = do
  (currTerm, _newTerm) <- updateTerm (const newTerm)

  when (newTerm > currTerm) $ do
    voteFor Nothing
    currentRole >>= \case
      Leader -> becomeFollower Nothing
      Candidate -> becomeFollower Nothing
      Follower -> pure ()
      NonMember -> pure ()

  pure $ compare newTerm currTerm

handleRequestVote ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  RequestVote node ->
  RaftT entry monitor node result state m ()
handleRequestVote (RequestVote candidateTerm candidateNode candidateLastLogIndex candidateLastLogIndexTerm True) = do
  -- A pre-vote must not change our state (term, vote, or timers)
  ourTerm <- use term
  s <- self
  r <- currentRole
  leader <- currentLeader
  heardFromLeaderRecently <- view electionTimer >>= lift . atomically . isRunning
  entries <- use commandLog
  let granted =
        candidateTerm > ourTerm
          && (candidateLastLogIndexTerm, candidateLastLogIndex) >= Log.lastLogInfo entries
          && r /= Leader
          && not (isJust leader && heardFromLeaderRecently)
  Transformer.sendRPCResult
    candidateNode
    ( RVR $
        RequestVoteResult
          { rvrVoterNode = s,
            rvrVoterTerm = ourTerm,
            rvrVoteGranted = granted,
            rvrPreVote = True
          }
    )
handleRequestVote (RequestVote candidateTerm candidateNode candidateLastLogIndex candidateLastLogIndexTerm False) = do
  termOrdering <- handleTermNumber candidateTerm
  ourTerm <- use term
  s <- self
  trace (\ctx -> VoteRequestedBy ctx candidateTerm candidateNode)
  case termOrdering of
    LT ->
      Transformer.sendRPCResult
        candidateNode
        ( RVR $
            RequestVoteResult
              { rvrVoterNode = s,
                rvrVoterTerm = ourTerm,
                rvrVoteGranted = False,
                rvrPreVote = False
              }
        )
    _ -> do
      when (termOrdering == GT) $ leaderStepDown Nothing
      mAlreadyVoted <- use votedFor
      entries <- use commandLog
      case mAlreadyVoted of
        -- We haven't voted yet
        Nothing ->
          if candidateTerm >= ourTerm
            && (candidateLastLogIndexTerm, candidateLastLogIndex) >= Log.lastLogInfo entries
            then do
              voteFor (Just candidateNode)
              grantVote ourTerm
              trace (\ctx -> VotedFor ctx candidateTerm candidateNode)
            else do
              Transformer.sendRPCResult
                candidateNode
                ( RVR $
                    RequestVoteResult
                      { rvrVoterNode = s,
                        rvrVoterTerm = ourTerm,
                        rvrVoteGranted = False,
                        rvrPreVote = False
                      }
                )
        -- We already voted for this candidate
        Just someCandidate
          | someCandidate == candidateNode ->
              Transformer.sendRPCResult
                candidateNode
                ( RVR $
                    RequestVoteResult
                      { rvrVoterNode = s,
                        rvrVoterTerm = ourTerm,
                        rvrVoteGranted = True,
                        rvrPreVote = False
                      }
                )
        -- We already voted, for another candidate
        Just _ ->
          Transformer.sendRPCResult
            candidateNode
            ( RVR $
                RequestVoteResult
                  { rvrVoterNode = s,
                    rvrVoterTerm = ourTerm,
                    rvrVoteGranted = False,
                    rvrPreVote = False
                  }
            )
  where
    grantVote ourTerm = do
      s <- self
      Transformer.sendRPCResult
        candidateNode
        ( RVR $
            RequestVoteResult
              { rvrVoterNode = s,
                rvrVoterTerm = ourTerm,
                rvrVoteGranted = True,
                rvrPreVote = False
              }
        )
      r <- currentRole
      when (r == Follower) resetElectionTimer

handleRequestVoteResult ::
  ( Ord node,
    MonadAsync m,
    MonadMVar m,
    MonadTimer m
  ) =>
  RequestVoteResult node -> RaftT entry monitor node result state m ()
handleRequestVoteResult (RequestVoteResult voter voterTerm votedForUs True) = do
  _ <- handleTermNumber voterTerm
  use roleState >>= \case
    FR follower | votedForUs -> do
      let follower' = follower & followerPreVotes %~ Set.insert voter
      roleState .= FR follower'
      checkPreVotes (follower' ^. followerPreVotes)
    _ -> pure ()
handleRequestVoteResult (RequestVoteResult voter voterTerm votedForUs False) = do
  handleTermNumber voterTerm >>= \case
    LT -> pure () -- Vote request for an old term
    _ -> do
      use roleState >>= \case
        CR candidate
          | votedForUs -> do
              trace (`VoteGrantedFrom` voter)
              roleState .= CR (candidate & candidateVotes %~ Set.insert voter)
              checkElection
          | otherwise ->
              trace (`VoteDeniedFrom` voter)
        _ -> pure ()

handleInstallSnapshot ::
  (MonadMVar m, MonadAsync m, MonadTimer m, Ord node) =>
  InstallSnapshot node result state -> RaftT entry monitor node result state m ()
handleInstallSnapshot (InstallSnapshot leaderTerm leaderNode snapshot) =
  handleTermNumber leaderTerm >>= \case
    LT ->
      -- old term
      -- We reply so that the other node hopefully learns of our newer term
      -- and transitions to follower
      InstallSnapshotResult
        <$> use term
        <*> (view configuration <&> nodeId)
        <*> pure (sMetadata snapshot)
        >>= Transformer.sendRPCResult leaderNode . ISR
    _ -> do
      becomeFollower (Just leaderNode)
      persistSnapshot snapshot
      InstallSnapshotResult
        <$> use term
        <*> (view configuration <&> nodeId)
        <*> pure (sMetadata snapshot)
        >>= Transformer.sendRPCResult leaderNode . ISR

handleInstallSnapshotResult ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m,
    MonadTimer m
  ) =>
  InstallSnapshotResult node -> RaftT entry monitor node result state m ()
handleInstallSnapshotResult (InstallSnapshotResult responderTerm responderNode (SnapshotMetadata lastIncludedIndex _)) = do
  termComp <- handleTermNumber responderTerm
  ourRole <- currentRole
  when (ourRole == Leader && termComp == EQ) $ do
    updateMatchIndex responderNode lastIncludedIndex
    -- The only reason to send an 'InstallSnapshot' RPC
    -- (and thus get a result) is because a node has gotten behind
    -- in its entries. With the snapshot installed, we're free to
    -- send the rest of the logs
    sendAppendEntriesTo responderNode

handleClusterMembershipRequest ::
  ( Ord node,
    MonadMVar m,
    MonadAsync m
  ) =>
  ClusterMembershipRequest node -> RaftT entry monitor node result state m ()
handleClusterMembershipRequest request = do
  let (requester, resultCtor) = case request of
        ClusterMembershipJoinRequest r -> (r, ClusterMembershipJoinResult)
        ClusterMembershipLeaveRequest r -> (r, ClusterMembershipLeaveResult)
  currentRole >>= \case
    NonMember -> self >>= \s -> Transformer.sendRPCResult requester (CMR (resultCtor (Left (ClusterMembershipNoKnownLeader s))))
    Candidate -> self >>= \s -> Transformer.sendRPCResult requester (CMR (resultCtor (Left (ClusterMembershipNoKnownLeader s))))
    Follower ->
      currentLeader >>= \case
        Nothing -> do
          s <- self
          Transformer.sendRPCResult requester (CMR (resultCtor (Left (ClusterMembershipNoKnownLeader s))))
        Just leader -> Transformer.sendRPC leader (CM request) -- forward to leader
    Leader -> do
      s <- self
      pending <- pendingClusterMembershipChanges
      let -- Whether the committed configuration already says what the requester
          -- is asking for.
          alreadySettled cluster = case request of
            ClusterMembershipJoinRequest r -> r `Set.member` cluster
            ClusterMembershipLeaveRequest r -> r `Set.notMember` cluster

          ongoing = Transformer.sendRPCResult requester (CMR (resultCtor (Left (OngoingClusterMembershipChange s))))
      use clusterConfiguration >>= \case
        -- By design, we cannot handle more than one membership request
        -- at a time. The requester must retry later.
        --
        -- Note the early return: previously this answered with an error and
        -- then went on to initiate a second, concurrent change anyway.
        Joint {} -> ongoing
        Simple cluster
          | pending -> ongoing
          -- We distinguish between a request that succeeds the first
          -- and subsequent times to better track executions
          | alreadySettled cluster -> do
              trace (`MembershipChangeAlreadySettled` requester)
              Transformer.sendRPCResult requester (CMR (resultCtor (Right s)))
          | otherwise -> do
              trace MembershipChangeInitiated
              Transformer.sendRPCResult requester (CMR (resultCtor (Right s)))

              case request of
                ClusterMembershipJoinRequest _ -> do
                  -- By definition, a node that just joined
                  -- needs to catch up with a snapshot.
                  ( InstallSnapshot
                      <$> use term
                      <*> self
                      <*> currentSnapshot
                    )
                    >>= Transformer.sendRPC requester . IS
                  proposeClusterMembership (Joint cluster (Set.insert requester cluster))
                ClusterMembershipLeaveRequest _ ->
                  proposeClusterMembership (Joint cluster (Set.delete requester cluster))

handleClusterMembershipResult ::
  ( MonadMVar m,
    MonadAsync m,
    MonadTimer m,
    Ord node
  ) =>
  ClusterMembershipResult node -> RaftT entry monitor node result state m ()
handleClusterMembershipResult = \case
  ClusterMembershipJoinResult (Right leaderId) -> do
    becomeFollower (Just leaderId)
    trace JoinedCluster -- TODO: is this the right moment to trace this? Probably should wait until log is replicated
  ClusterMembershipJoinResult (Left _) -> pure ()
  ClusterMembershipLeaveResult (Right _) -> pure () -- Nothing to do until log entry is applied
  ClusterMembershipLeaveResult (Left _) -> pure ()

handleAdminRequest :: (Ord node, MonadMVar m, MonadAsync m) => AdminRequest node -> RaftT entry monitor node result state m ()
handleAdminRequest (Request reqId adminId _lowestOutstandingSeqNum (RegisterSession (Nonce hi lo))) = do
  -- TODO: register session and generate a session ID
  --       Currently, admins do not have non-idempotent request types,
  --       so it doesn't have the same mechanism that clients do
  cv <- currentClusterView
  mLeader <- currentLeader
  Transformer.sendAdminResponse adminId (Response reqId mLeader (SessionRegistered (SessionId hi lo) cv))
handleAdminRequest (Request reqId adminId _lowestOutstandingSeqNum Heartbeat) = do
  mLeader <- currentLeader
  clusterView <- currentClusterView
  Transformer.sendAdminResponse adminId (Response reqId mLeader (HeartbeatEcho clusterView mempty))
-- Admins have no monitors to cancel
handleAdminRequest (Request _ _ _ CancelMonitor) = pure ()
handleAdminRequest req@(Request reqId adminId _lowestOutstandingSeqNum (RequestPayload command)) = do
  trace (`AdminRequestReceived` req)
  mLeaderId <- currentLeader
  cv <- currentClusterView
  case command of
    ShutDown -> do
      view exitLock >>= lift . atomically . void . (`tryPutTMVar` ())
      Transformer.sendAdminResponse adminId (Response reqId mLeaderId (ResponsePayload Admin.ShutdownInitiated))
    GetClusterConfiguration ->
      currentRole >>= \case
        Leader ->
          use clusterConfiguration >>= \conf ->
            Transformer.sendAdminResponse
              adminId
              (Response reqId mLeaderId (ResponsePayload $ Admin.ClusterConfigurationIs conf))
        _ -> Transformer.sendAdminResponse adminId (Response reqId mLeaderId (NotLeader cv))
    (JoinCluster target) -> do
      self >>= Transformer.sendRPC target . CM . ClusterMembershipJoinRequest
      Transformer.sendAdminResponse adminId (Response reqId mLeaderId (ResponsePayload Admin.JoinInitiated))
    LeaveCluster -> do
      s <- self
      enqueueEvent (EventRPC (CM (ClusterMembershipLeaveRequest s)))
      Transformer.sendAdminResponse adminId (Response reqId mLeaderId (ResponsePayload Admin.LeaveInitiated))
