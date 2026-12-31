{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitForAll #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}

module Test.Distributed.Consensus.Raft.Properties
  ( FaultInjection (..),
    allProperties,
    streamSeesEveryTransitionProperty,
  )
where

import Control.Applicative ((<|>))
import Control.Monad (mfilter, unless, void, when)
import Control.Monitor
  ( allOf,
    assert,
    both,
    eventually,
    nonEmptyStep,
    predicate,
    step,
    whenever,
    (<?>),
  )
import Data.Foldable (for_, toList)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe)
import Data.Sequence (ViewL (..), (|>))
import qualified Data.Sequence as Seq
import qualified Data.Set as Set
import qualified Data.Text as Text
import Distributed.Consensus.Raft
  ( Command (..),
    CommandResponse (..),
    Event (..),
    EventContext (..),
    LogEntry (..),
    LogIndex,
    RaftTrace (..),
    Request (..),
    SessionRegistrationResponse (..),
    SnapshotMetadata (SnapshotMetadata),
    Term,
  )
import Distributed.Consensus.Raft.Client (ClientOperation (..), RequestPayload (..))
import Test.Distributed.Consensus.Raft.Client (StreamTrace (..))
import Test.Distributed.Consensus.Raft.Scenario
  ( Scenario,
    StreamEvent (..),
    StreamScenario,
    clusterMembershipChangeCompleted,
    clusterMembershipChangeInitiated,
    commandReceived,
    commandResponded,
    joinClusterCommandReceived,
    leaveClusterCommandReceived,
    membershipSettled,
    sessionRegistrationReceived,
    sessionRegistrationResponded,
  )
import Test.StateMachine (Watch)

-- | Whether we expect the cluster to always respond, or not.
--
-- In general, with faults, Raft clusters are not expected to be live.
-- However, if the fault injector is turned off, we DO expect an answer!
data FaultInjection
  = NoFaultInjection
  | FaultInjection

-- It's still not clear to me why, but without the explicit forall here,
-- RaftTrace events don't get picked up.
allProperties ::
  forall entry node result state.
  ( Eq entry,
    Ord node,
    Show node,
    Show entry
  ) =>
  (Watch -> [entry] -> Bool) -> FaultInjection -> Scenario entry node result state
allProperties fires faultInjection =
  let -- Properties in Figure 3 of the Raft paper
      coreRaftProperties =
        [ singleLeaderPerTermProperty,
          leaderAppendOnlyProperty,
          logMatchingProperty,
          leaderCompletenessProperty,
          stateMachineSafetyProperty
        ]
      otherProperties =
        [ singleVoteCastPerTermProperty,
          monotonicallyIncreasingTermProperty,
          indexRelationshipProperty,
          monotonicallyIncreasingLastAppliedIndexProperty,
          monotonicallyIncreasingCommitIndexProperty,
          clientRequestExecutedAtMostOnceProperty,
          singleConfigurationChangeInFlight,
          monitorsSeeEveryTransitionProperty fires faultInjection
        ]
      noFaultProperties = case faultInjection of
        NoFaultInjection ->
          [ allAcceptedCommandReceiveResponseProperty,
            allRequestedSessionRegistrationsReceiveResponseProperty,
            allAcceptedClusterMembershipRequestsResultInNewClusterConfiguration,
            allAdminRequestToJoinComplete,
            allAdminRequestToLeaveComplete
          ]
        FaultInjection -> []
   in void $
        allOf (coreRaftProperties <> otherProperties <> noFaultProperties)

-- | Check that a stream opened before any command was sent reports every state
-- transition, in order, exactly once. With faults, the stream may be cut short,
-- but it is still expected to be contiguous.
--
-- Only the results which the client has yet to receive are kept in memory.
streamSeesEveryTransitionProperty ::
  (Eq result, Show result) =>
  FaultInjection ->
  -- | State transition, and the result that the stream should report for it
  (state -> entry -> (state, Maybe result)) ->
  -- | Initial state
  state ->
  StreamScenario entry result
streamSeesEveryTransitionProperty faultInjection transition initialState =
  go initialState 0 Seq.empty <?> "A stream missed or repeated a state transition"
  where
    go !state !lastIx !due =
      awaitEvent due $ \case
        -- Every node applies the same entries; only the first time matters
        EntryApplied ix entry
          | ix > lastIx ->
              let (state', result) = transition state entry
               in go state' ix (maybe due (due |>) result)
          | otherwise -> go state lastIx due
        FromStream (Streamed result) -> case Seq.viewl due of
          expected :< rest -> do
            assert
              ("Expected " <> Text.show expected <> " but received " <> Text.show result)
              (result == expected)
            go state lastIx rest
          EmptyL -> fail ("Received " <> show result <> " without a matching state transition")
        FromStream StreamAborted -> aborted

    -- Without faults, the stream cannot end while results are outstanding
    awaitEvent due = case faultInjection of
      NoFaultInjection | not (Seq.null due) -> nonEmptyStep
      _ -> step (Seq.null due)

    aborted = step False (const aborted)

-- | Ensure that in each term where a leader is elected, no other leader
-- is elected
singleLeaderPerTermProperty :: Scenario entry node result state
singleLeaderPerTermProperty = go mempty <?> "Another leader elected for the same term"
  where
    go seenTerms =
      step
        ()
        ( \case
            LeaderElected (EventContext term _) -> do
              assert
                "Expecting at most one leader per term"
                (Set.notMember term seenTerms)
              go (Set.insert term seenTerms)
            _ -> go seenTerms
        )

-- | Ensure that a node casts at most one vote per term
--
-- Note that under fault conditions, the same vote for the same term may be cast multiple
-- times. I consider this acceptable; votes are idempotent
singleVoteCastPerTermProperty :: (Ord node, Show node) => Scenario entry node result state
singleVoteCastPerTermProperty = go mempty <?> "More than one vote cast per term"
  where
    go votes =
      step
        ()
        ( \case
            VotedFor (EventContext voterTerm voterNode) _ candidate -> do
              assert
                ("Expecting a node to cast at most one vote per term: " <> Text.show votes)
                ( case Map.lookup (voterTerm, voterNode) votes of
                    Nothing -> True
                    Just candidate' -> candidate == candidate' -- allow multiple identical vote for idempotence
                )
              go (Map.insert (voterTerm, voterNode) candidate votes)
            _ -> go votes
        )

-- | Check that a client monitor has witnessed all state transitions
monitorsSeeEveryTransitionProperty :: (Watch -> [entry] -> Bool) -> FaultInjection -> Scenario entry node result state
monitorsSeeEveryTransitionProperty fires faultInjection = go mempty mempty mempty <?> "A monitor missed a state transition"
  where
    go !applied !monitors !due =
      step
        ()
        ( \case
            EventReceived _ (EventIncomingClientRequest requests) ->
              let new = Map.fromList [(reqId, (w, Nothing)) | Request reqId _ _ (RequestPayload (Notify w Nothing)) <- toList requests]
               in go applied (Map.unionWith restart monitors new) due
            MonitorRegistered _ reqId ix ->
              go applied (Map.adjust (fmap (<|> Just ix)) reqId monitors) due
            MonitorTriggered _ reqId ix -> do
              for_ (Map.lookup reqId monitors) $ \(w, mSince) ->
                for_ (mfilter (< ix) mSince) $ \since ->
                  assert
                    (Text.show (reqId, w) <> " triggered at " <> Text.show ix <> " after being registered at " <> Text.show since)
                    (filter (firesAt applied w) (filter (> since) (Map.keys (Map.takeWhileAntitone (<= ix) applied))) == [ix])
              go applied monitors due
            LogEntryApplied _ _ ix entry
              | Map.notMember ix applied ->
                  let applied' = Map.insert ix entry applied
                      newlyDue =
                        [ reqId
                        | NoFaultInjection <- [faultInjection],
                          (reqId, (w, Just since)) <- Map.toList monitors,
                          since < ix,
                          Set.notMember reqId due,
                          firesAt applied' w ix
                        ]
                   in foldr
                        (\reqId rest -> void (both (eventually (triggered reqId)) rest))
                        (go applied' monitors (due <> Set.fromList newlyDue))
                        newlyDue
            _ -> go applied monitors due
        )

    -- A monitor sent without progress means the client never heard that it was
    -- pending, which can only happen if messages are lost
    restart old new = case faultInjection of
      FaultInjection | (_, Nothing) <- new -> new
      _ -> old

    firesAt applied w ix = fires w (Map.elems (Map.takeWhileAntitone (<= ix) applied))

    triggered reqId = predicate $ \case
      MonitorTriggered _ reqId' _ | reqId == reqId' -> Just ()
      _ -> Nothing

-- | Ensure that each node witnesses terms that increase monotonically
monotonicallyIncreasingTermProperty :: (Ord node) => Scenario entry node result state
monotonicallyIncreasingTermProperty = go mempty <?> "Term not increased monotonically"
  where
    go latestKnownTerms =
      step
        ()
        ( \e -> case roleTerm e of
            Nothing -> go latestKnownTerms
            Just (node, newTerm) -> do
              case Map.lookup node latestKnownTerms of
                Nothing -> pure ()
                Just latestTerm ->
                  assert
                    "Expecting terms to increase monotonically"
                    (latestTerm <= newTerm)
              go (Map.insert node newTerm latestKnownTerms)
        )

    roleTerm (LeaderElected (EventContext t n)) = Just (n, t)
    roleTerm (BecameCandidate (EventContext t n)) = Just (n, t)
    roleTerm (BecameFollower (EventContext t n)) = Just (n, t)
    roleTerm _ = Nothing

-- | Ensure that each node's last applied index increases monotonically.
monotonicallyIncreasingLastAppliedIndexProperty :: (Ord node) => Scenario entry node result state
monotonicallyIncreasingLastAppliedIndexProperty = go mempty <?> "Last applied index not increasing monotonically"
  where
    go acc =
      step
        ()
        ( \case
            LastAppliedIndexIncreasedTo (EventContext _ node) lastApplied -> do
              case Map.lookup node acc of
                Nothing -> pure ()
                Just prevLastApplied ->
                  assert
                    "Expecting last applied index to increase monotonically"
                    (prevLastApplied <= lastApplied)

              go (Map.insert node lastApplied acc)
            Crashed node -> go (Map.delete node acc)
            _ -> go acc
        )

-- | Ensure that each node's commit index increases monotonically.
monotonicallyIncreasingCommitIndexProperty :: (Ord node) => Scenario entry node result state
monotonicallyIncreasingCommitIndexProperty = go mempty <?> "Commit index not increasing monotonically"
  where
    go acc =
      step
        ()
        ( \case
            CommitIndexIncreasedTo (EventContext _ node) commitIndex -> do
              case Map.lookup node acc of
                Nothing -> pure ()
                Just prevCommitIndex ->
                  assert
                    "Expecting commit index to increase monotonically"
                    (prevCommitIndex <= commitIndex)

              go (Map.insert node commitIndex acc)
            _ -> go acc
        )

-- | Ensure that a request can only be applied to the state once.
--
-- Note that it can still be appended to the log more than once; idempotency is on
-- the state machine application only.
clientRequestExecutedAtMostOnceProperty :: Scenario entry node result state
clientRequestExecutedAtMostOnceProperty = go mempty mempty <?> "A client request was executed more than once"
  where
    go !appended !applied =
      step
        ()
        ( \case
            LogEntryAppended _ term ix (LogEntryCommand (Command reqId _ _)) ->
              go (Map.insert (term, ix) reqId appended) applied
            LogEntryApplied _ term ix _ ->
              case Map.lookup (term, ix) appended of
                Nothing -> go appended applied
                Just reqId -> case Map.lookup reqId applied of
                  Nothing -> go appended (Map.insert reqId ix applied)
                  Just firstAppliedIx -> do
                    assert
                      ( mconcat
                          [ "Request ",
                            Text.show reqId,
                            " applied at log index ",
                            Text.show firstAppliedIx,
                            " and again at log index ",
                            Text.show ix
                          ]
                      )
                      (firstAppliedIx == ix)
                    go appended applied
            _ -> go appended applied
        )

-- | Ensure that every command that was acknowledged by the leader
-- receives a response with the same request ID.
allAcceptedCommandReceiveResponseProperty :: Scenario entry node result state
allAcceptedCommandReceiveResponseProperty = go
  where
    go = void $ whenever commandReceived $ \(_, reqId, _) ->
      let thisCommandResponded =
            commandResponded >>= \(_, CommandResponse _result' reqId') ->
              predicate $ \_ -> unless (reqId == reqId') Nothing
       in eventually thisCommandResponded <?> "Never received a response for " <> Text.show reqId

-- | Ensure that every session registration that was acknowledged by the leader
-- receives a response with the same request ID.
allRequestedSessionRegistrationsReceiveResponseProperty :: Scenario entry node result state
allRequestedSessionRegistrationsReceiveResponseProperty = go
  where
    go = void $ whenever sessionRegistrationReceived $ \(_, reqId, sessId) ->
      let thisSessionRegistrationResponded =
            sessionRegistrationResponded >>= \(_, SessionRegistrationResponse sessId' reqId') ->
              predicate $ \_ -> unless (reqId == reqId' && sessId == sessId') Nothing
       in eventually thisSessionRegistrationResponded <?> "Never received a response for session registration " <> Text.show reqId

singleConfigurationChangeInFlight :: (Ord node) => Scenario entry node result state
singleConfigurationChangeInFlight = go mempty <?> "A leader appended a configuration change while another was not completed"
  where
    go leaders =
      step
        ()
        ( \case
            LeaderElected (EventContext _ node) -> go (Map.insert node False leaders)
            BecameFollower (EventContext _ node) -> go (Map.delete node leaders)
            BecameCandidate (EventContext _ node) -> go (Map.delete node leaders)
            BecameNonMember (EventContext _ node) -> go (Map.delete node leaders)
            Crashed node -> go (Map.delete node leaders)
            MembershipChangeApplied (EventContext _ node) _ -> go (Map.adjust (const False) node leaders)
            LogEntryAppended (EventContext _ node) _ _ (LogEntryMembershipChange _) ->
              case Map.lookup node leaders of
                Just True -> assert "Expecting at most one unapplied configuration change" False
                Just False -> go (Map.insert node True leaders)
                Nothing -> go leaders
            _ -> go leaders
        )

-- | Ensure that every cluster membership change that's accepted by a leader
-- is seen through by the same leader
allAcceptedClusterMembershipRequestsResultInNewClusterConfiguration :: (Eq node) => Scenario entry node result state
allAcceptedClusterMembershipRequestsResultInNewClusterConfiguration =
  go <?> "An accepted cluster membership request did not result in new configuration"
  where
    go = void $ whenever clusterMembershipChangeInitiated $ \ctx ->
      eventually
        ( clusterMembershipChangeCompleted >>= \ctx' ->
            predicate $ \_ -> unless (ctx == ctx') Nothing
        )

allAdminRequestToJoinComplete :: (Ord node, Show node) => Scenario entry node result state
allAdminRequestToJoinComplete =
  go <?> "A command to join a cluster did not result in new cluster membership"
  where
    -- The authority on whether a node is in the cluster is the
    -- leader that applies the new configuration, not the joining node
    go = void $ whenever joinClusterCommandReceived $ \(EventContext _ nodeJoining) ->
      eventually (membershipSettled (Set.member nodeJoining) nodeJoining)
        <?> "A command to "
        <> Text.show nodeJoining
        <> " to join a cluster did not result in new cluster membership"

allAdminRequestToLeaveComplete :: (Show node, Ord node) => Scenario entry node result state
allAdminRequestToLeaveComplete =
  go
  where
    go = void $ whenever leaveClusterCommandReceived $ \(EventContext _ nodeLeaving) ->
      -- This is quite subtle. Basically, the cluster can replicate, commit, and apply a cluster
      -- configuration change without the node leaving the cluster ever knowing. Consider a cluster
      -- of three nodes [A, B, C], where C is leaving; join configurations [A, B] and [A, B, C] have
      -- quorum with just A and B acknowledging and applying the configuration state.
      --
      -- Therefore, the true mark of whether a node has left a cluster is not from the point-of-view
      -- of that node, but from the point-of-view of the leader, that emits a
      -- 'MembershipChangeApplied'
      eventually (membershipSettled (Set.notMember nodeLeaving) nodeLeaving)
        <?> "A command to "
        <> Text.show nodeLeaving
        <> " to leave a cluster did not result in new cluster membership"

data NodeIndexes
  = NodeIndexes
      -- | Last applied index
      !LogIndex
      -- | Commit index
      !LogIndex
      -- | Last log index
      !LogIndex

-- | Ensures that the following relationship holds for each node individually:
--
--    appliex index  <=  commit index  <=  log length
indexRelationshipProperty :: (Ord node) => Scenario entry node result state
indexRelationshipProperty = go mempty <?> "index relationship did not hold"
  where
    checkState node acc =
      case Map.lookup node acc of
        Nothing -> assert "Incomplete state" False
        Just (NodeIndexes lastApplied committed lastIndex) -> do
          assert "last_applied_index <= commit_index violated" (lastApplied <= committed)
          assert "commit_index <= last_index violated" (committed <= lastIndex)
    go acc =
      step
        ()
        ( \case
            LastAppliedIndexIncreasedTo (EventContext _ node) lastApplied -> do
              let newAcc =
                    Map.alter
                      ( \case
                          Nothing -> Just (NodeIndexes lastApplied 0 0)
                          Just (NodeIndexes _ y z) -> Just (NodeIndexes lastApplied y z)
                      )
                      node
                      acc
              checkState node newAcc
              go newAcc
            CommitIndexIncreasedTo (EventContext _ node) commitIndex -> do
              let newAcc =
                    Map.alter
                      ( \case
                          Nothing -> Just (NodeIndexes 0 commitIndex 0)
                          Just (NodeIndexes x _ z) -> Just (NodeIndexes x commitIndex z)
                      )
                      node
                      acc
              checkState node newAcc
              go newAcc
            LastLogIndexChangedTo (EventContext _ node) lastLogIndex -> do
              let newAcc =
                    Map.alter
                      ( \case
                          Nothing -> Just (NodeIndexes 0 0 lastLogIndex)
                          Just (NodeIndexes x y _) -> Just (NodeIndexes x y lastLogIndex)
                      )
                      node
                      acc
              checkState node newAcc
              go newAcc
            Crashed node -> go (Map.delete node acc)
            _ -> go acc
        )

-- | If two logs contain an entry with the same index and term, then the
-- logs are identical in all entries up through the given index
logMatchingProperty :: (Ord node, Eq entry) => Scenario entry node result state
logMatchingProperty = go mempty mempty <?> "Conflicting entries appended at the same index and term"
  where
    go logs seen =
      step
        ()
        ( \case
            LogEntryAppended (EventContext _ node) term logIndex entry -> do
              let prefix = Map.takeWhileAntitone (< logIndex) (Map.findWithDefault mempty node logs)

              assert
                "Expecting a contiguous log"
                (logIndex == 1 || Map.member (pred logIndex) prefix)

              -- Performance optimization: comparing prefix and prefix'
              -- scales linearly with the runtime of the simulation, since prefix and prefix'
              -- grow. This is bad for long-running simulations.
              --
              -- However, if you look below, we only ever append to the internal state. This means that
              -- prefix and prefix' can only differ if:
              --   * init prefix and init prefix' differ OR
              --   * lookupMax prefix and lookupMax prefix' differ
              --
              -- The key here is that every element in the prefix will go through this
              -- assertion, so it's safe to only look at, and store, the tip of the prefix. And
              -- now the comparison is O(1), letting us run this property forever
              let prefixTip = Map.lookupMax prefix
              case Map.lookup (term, logIndex) seen of
                Nothing -> pure ()
                Just (entry', prefixTip') -> do
                  assert "Different entries for the same term and log index" (entry == entry')
                  assert
                    ( "Log prefix before term "
                        <> Text.show term
                        <> " and log index "
                        <> Text.show logIndex
                        <> " differs"
                    )
                    (prefixTip == prefixTip')

              go
                (Map.insert node (Map.insert logIndex term prefix) logs)
                (Map.insertWith (\_ old -> old) (term, logIndex) (entry, prefixTip) seen)
            -- A snapshot is special because it serves as the log prefix
            SnapshotApplied (EventContext _ node) (SnapshotMetadata lastLogIndex lastTerm) -> do
              let thisNode = Map.findWithDefault mempty node logs
              if Map.member (lastTerm, lastLogIndex) seen
                then
                  let following
                        | Map.lookup lastLogIndex thisNode == Just lastTerm = snd (Map.split lastLogIndex thisNode)
                        | otherwise = mempty
                   in go
                        (Map.insert node (Map.insert lastLogIndex lastTerm following) logs)
                        seen
                else do
                  assert
                    ( "Expecting a snapshot at term "
                        <> Text.show lastTerm
                        <> " and log index "
                        <> Text.show lastLogIndex
                    )
                    False
                  go logs seen
            _ -> go logs seen
        )

-- | If a node has applied a log entry at a given index to its state machine, no other node
-- will ever apply a different log entry for the same index.
stateMachineSafetyProperty :: (Show entry, Eq entry) => Scenario entry node result state
stateMachineSafetyProperty = go mempty <?> "Conflicting entries applied at the same index"
  where
    go acc =
      step
        ()
        ( \case
            LogEntryApplied _ term logIndex entry -> do
              case Map.lookup logIndex acc of
                -- First time this entry has been seen
                Nothing -> go (Map.insert logIndex (term, entry) acc)
                Just (term', entry') ->
                  assert
                    ( "Expecting the same entry to be applied at index "
                        <> Text.show logIndex
                        <> " but saw "
                        <> Text.show (term', entry')
                        <> " and "
                        <> Text.show (term, entry)
                    )
                    (term' == term && entry' == entry)
            _ -> go acc
        )

leaderAppendOnlyProperty :: (Ord node) => Scenario entry node result state
leaderAppendOnlyProperty = go mempty mempty <?> "A leader overwrite or deleted an entry from its own log"
  where
    go !lastIx !leaders =
      step
        ()
        ( \case
            LeaderElected (EventContext _ n) -> go lastIx (Set.insert n leaders)
            BecameFollower (EventContext _ n) -> go lastIx (Set.delete n leaders)
            BecameCandidate (EventContext _ n) -> go lastIx (Set.delete n leaders)
            BecameNonMember (EventContext _ n) -> go lastIx (Set.delete n leaders)
            GracefulShutdown (EventContext _ n) -> go lastIx (Set.delete n leaders)
            Crashed n -> go (Map.delete n lastIx) (Set.delete n leaders)
            LogEntryAppended (EventContext _ n) _ ix _ -> do
              when (n `Set.member` leaders) $
                case Map.lookup n lastIx of
                  Nothing -> pure ()
                  Just prev ->
                    assert
                      ("Leader appended at index " <> Text.show ix <> " but its last index was " <> Text.show prev)
                      (ix == succ prev)
              go (Map.insert n ix lastIx) leaders
            LastLogIndexChangedTo (EventContext _ n) ix -> do
              when (n `Set.member` leaders) $
                case Map.lookup n lastIx of
                  Nothing -> pure ()
                  Just prev ->
                    assert
                      "Leader's last log index regressed"
                      (ix >= prev)
              go (Map.insert n ix lastIx) leaders
            _ -> go lastIx leaders
        )

data NodeLog = NodeLog !LogIndex !(Map LogIndex Term)

data Committed
  = NothingCommitted
  | Committed !LogIndex !Term

leaderCompletenessProperty :: (Ord node) => Scenario entry node result state
leaderCompletenessProperty = go mempty NothingCommitted <?> "A leader is missing an entry that was previously committed"
  where
    go !logs !committed =
      step
        ()
        ( \case
            LogEntryAppended (EventContext _ n) t ix _ ->
              go (Map.alter (Just . appendEntry ix t . fromMaybe emptyNodeLog) n logs) committed
            LastLogIndexChangedTo (EventContext _ n) ix ->
              go (Map.adjust (\(NodeLog _ runs) -> NodeLog ix runs) n logs) committed
            SnapshotApplied (EventContext _ n) (SnapshotMetadata ix t) -> do
              let update l@(NodeLog lastIx runs)
                    | termAt ix l == Just t = l
                    | otherwise = NodeLog (max ix lastIx) (Map.insert ix t (Map.dropWhileAntitone (<= ix) runs))
               in go (Map.alter (Just . update . fromMaybe emptyNodeLog) n logs) committed
            CommitIndexIncreasedTo (EventContext _ n) c
              | Just t <- Map.lookup n logs >>= termAt c -> case committed of
                  Committed c' t' | c == c' -> do
                    assert ("Index " <> Text.show c <> "committed in two separate terms: " <> Text.show t <> " and " <> Text.show t') (t == t')
                    go logs committed
                  Committed c' _ | c < c' -> go logs committed
                  _ -> go logs (Committed c t)
            LeaderElected (EventContext term n) -> do
              case committed of
                NothingCommitted -> pure ()
                Committed c t -> do
                  let nodeLog = Map.findWithDefault emptyNodeLog n logs
                      NodeLog lastIx _ = nodeLog

                  assert ("Incongruent last index for leader of term " <> Text.show term) (lastIx >= c)

                  for_ (termAt c nodeLog) $ \t' ->
                    assert ("Incongruent terms for leader at term " <> Text.show term) (t' == t)

              go logs committed
            _ -> go logs committed
        )
      where
        emptyNodeLog = NodeLog 0 mempty

        appendEntry !ix !t (NodeLog _ runs) =
          let kept = Map.takeWhileAntitone (< ix) runs
           in NodeLog ix $ case Map.lookupMax kept of
                Just (_, t') | t' == t -> kept
                _ -> Map.insert ix t kept

        termAt ix (NodeLog _ runs) = snd <$> Map.lookupLE ix runs
