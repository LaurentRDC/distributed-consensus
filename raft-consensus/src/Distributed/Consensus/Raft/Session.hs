{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE TupleSections #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- Interface to interact with a Raft cluster via a session. This module
-- provides building blocks to represent both client and admin sessions.
--
-- You are not supposed to use this module directly!
module Distributed.Consensus.Raft.Session
  ( -- * Interface
    withSession,
    Session,

    -- ** Session information
    sessionId,
    lowestUnacknowledgedSequenceNum,
    setLeader,

    -- ** Requests
    withRequest,
    PendingRequest,
    sendRequest,
    awaitResult,
    SessionError (..),

    -- ** Streams
    stream,
    Stream,
    nextResults,
    stopStream,
    StreamError (..),

    -- ** Configuration
    SessionImplementation (..),
    randomNonce,
    defaultHeartbeatInterval,

    -- *** Retrying
    RetryPolicyM,
    defaultRetryPolicy,

    -- ** Messaging
    Request (..),
    RequestPayload (..),
    Response (..),
    ResponsePayload (..),

    -- * Re-exports
    SessionId,
    ClusterView (..),
    SequenceNum,
    Microseconds,
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent.Class.MonadSTM
  ( MonadSTM,
    STM,
    TMVar,
    TQueue,
    TVar,
    atomically,
    check,
    flushTQueue,
    modifyTVar',
    newEmptyTMVar,
    newTQueueIO,
    newTVarIO,
    orElse,
    readTMVar,
    readTVar,
    readTVarIO,
    retry,
    stateTVar,
    tryPutTMVar,
    writeTQueue,
    writeTVar,
  )
import Control.Exception (Exception)
import Control.Monad (forever, unless, void, when)
import Control.Monad.Class.MonadAsync (MonadAsync (async), async, link, withAsync)
import Control.Monad.Class.MonadFork (MonadFork (..))
import Control.Monad.Class.MonadThrow (MonadMask, MonadThrow (throwIO), bracket, onException)
import Control.Monad.Class.MonadTimer (MonadTimer, registerDelay, threadDelay)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Retry (RetryPolicyM, RetryStatus (..), applyPolicy, constantDelay, defaultRetryStatus)
import Data.Foldable (for_, traverse_)
import Data.Functor ((<&>))
import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.List.NonEmpty as NonEmpty
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft.Domain (ClusterConfiguration (Simple), ClusterView (ClusterView), LogIndex, Nonce, SequenceNum, SessionId, allNodes)
import Distributed.Consensus.Raft.Messaging (Request (..), RequestPayload (..), Response (..), ResponsePayload (..))
import qualified Distributed.Consensus.Raft.Messaging as Messaging
import Distributed.Consensus.Raft.Timer (Microseconds)
import System.Random.Stateful (globalStdGen, uniformM)

-- | Implementation of communication between a session and a cluster.
data SessionImplementation id node request response m = SessionImplementation
  { implSendRequest :: node -> Request id node request -> m (),
    implReceiveResponse :: m (Response id node response),
    implGenerateNonce :: m Nonce,
    implMakeRequestId :: SessionId -> SequenceNum -> id,
    implMakeRegistrationId :: Nonce -> id,
    implRetryPolicy :: RetryPolicyM m,
    implHeartbeatInterval :: Microseconds
  }

-- | Default session heartbeat interval of 30 seconds
--
-- @since 0.4.0.0
defaultHeartbeatInterval :: Microseconds
defaultHeartbeatInterval = 30_000_000

-- | Pause 100 ms between attempts, until the request timeout is reached.
defaultRetryPolicy :: (Monad m) => RetryPolicyM m
defaultRetryPolicy = constantDelay 100_000

-- | Generate a random 'SessionId'
randomNonce :: (MonadIO m) => m Nonce
randomNonce = liftIO $ uniformM globalStdGen

-- | Open a session, and run an action with a handle
-- to this session (of type 'Session').
--
-- It is perfectly fine to either share the 'Session' across threads,
-- or send requests from their own threads.
withSession ::
  ( MonadAsync m,
    MonadFork m,
    MonadMask m,
    MonadTimer m,
    Ord id,
    Ord node
  ) =>
  -- | self identification
  node ->
  -- | Nodes of the cluster to contact
  NonEmpty node ->
  -- | Implementation details
  SessionImplementation id node request response m ->
  (Session id node request response m -> m a) ->
  m a
withSession self seeds impl f = do
  chan <-
    Channel self
      <$> newTVarIO (NonEmpty.head seeds)
      <*> newTVarIO (ClusterView 0 (Simple (Set.fromList (NonEmpty.toList seeds))))
      <*> pure impl
      <*> newTVarIO mempty
      <*> newTVarIO mempty

  let recvLoop = forever $ do
        implReceiveResponse impl >>= \resp -> do
          let deliver = do
                mail <- readTVar chan.mailbox
                -- Using 'tryPutTMVar' here in case a response is duplicated
                for_ (Map.lookup (responseRequestId resp) mail) $ \box -> void $ tryPutTMVar box resp

          isStream <- receiveStream chan resp
          unless isStream $ atomically $ case responsePayload resp of
            -- Not a final response, so the request remains in the mailbox
            MonitorPending ix ->
              modifyTVar' chan.monitorProgress (Map.adjust (advanceTo (Just ix)) (responseRequestId resp))
            -- Recorded here, such that progress is kept even if the heartbeat
            -- has timed out in the meantime
            HeartbeatEcho _ upTo -> do
              modifyTVar' chan.monitorProgress $
                Map.map $ \monitor ->
                  -- Streams only progress through their items
                  if isJust monitor.monitorStream
                    then monitor
                    else advanceTo (Map.lookup monitor.monitorSeqNum upTo) monitor
              deliver
            _ -> deliver

  withAsync recvLoop $ \thread -> do
    link thread

    session <-
      Session chan
        <$> registerSession chan
        <*> newTVarIO 0
        <*> newTVarIO mempty

    -- This is the simplest heartbeat loop possible
    -- TODO: there must be an elegant way to have a timer
    --       such that a heartbeat is only sent in case no other requests
    --       have been sent
    let interval = impl.implHeartbeatInterval
        heartbeatLoop = forever $ do
          threadDelay (fromIntegral interval)
          void $ heartbeat session interval

    withAsync heartbeatLoop $ \heartbeatTid -> do
      link heartbeatTid
      f session
  where
    registerSession chan = do
      nonce <- implGenerateNonce chan.implementation
      let req =
            Request
              { requestId = chan.implementation.implMakeRegistrationId nonce,
                requestOriginator = chan.node,
                requestOldestOutstanding = 0,
                requestPayload = RegisterSession nonce
              }

          accept = \case
            SessionRegistered sid _ -> pure (Right sid)
            _ -> throwIO UnexpectedResponse

          attempt status =
            requestWithin chan 1_000_000 Nothing req accept >>= \case
              Right sid -> pure sid
              Left err@Timeout -> retryOr err status
              Left err@NoKnownLeader -> retryOr err status
              Left err -> throwIO err

          retryOr err status =
            newTVarIO False -- no deadline
              >>= pauseFor chan.implementation status
              >>= \case
                Proceed status' -> attempt status'
                _ -> throwIO err
      attempt defaultRetryStatus

data Channel id node request response m
  = Channel
  { node :: !node,
    leader :: !(TVar m node),
    clusterView :: !(TVar m (ClusterView node)),
    implementation :: SessionImplementation id node request response m,
    mailbox :: TVar m (Map id (TMVar m (Response id node response))),
    monitorProgress :: TVar m (Map id (Monitor id node request response m))
  }

data Monitor id node request response m
  = Monitor
  { monitorSeqNum :: !SequenceNum,
    monitorUpTo :: !(Maybe LogIndex),
    monitorResume :: Maybe LogIndex -> Request id node request,
    -- | For streaming monitors only: where to put results, and why the stream
    -- has ended, if it has
    monitorStream :: !(Maybe (TQueue m response, TVar m (Maybe StreamError)))
  }

advanceTo :: Maybe LogIndex -> Monitor id node request response m -> Monitor id node request response m
advanceTo upTo monitor = monitor {monitorUpTo = max upTo monitor.monitorUpTo}

data Session id node request response m
  = Session
  { channel :: Channel id node request response m,
    sessionId :: !SessionId,
    nextSequenceNum :: !(TVar m SequenceNum),
    outstanding :: !(TVar m (Set SequenceNum))
  }

-- | Force-set a leader to this session.
--
-- This should only be used in case no leader is known by any of the
-- cluster nodes.
setLeader :: (MonadSTM m) => Session id node request response m -> node -> m ()
setLeader session newLeader =
  atomically (writeTVar session.channel.leader newLeader)

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: (MonadSTM m) => Session id node request response m -> STM m SequenceNum
lowestUnacknowledgedSequenceNum session =
  readTVar (outstanding session)
    <&> Set.lookupMin
    >>= maybe (readTVar (nextSequenceNum session)) pure

-- | Whether a request counts towards 'lowestUnacknowledgedSequenceNum'
data Tracking = Tracked | Untracked
  deriving (Eq)

newRequest ::
  (MonadSTM m) =>
  Session id node request response m ->
  Tracking ->
  RequestPayload request ->
  m (SequenceNum, Request id node request)
newRequest session tracking payload = do
  (seqNum, oldestOutstanding) <- atomically $ do
    nextSeqNum <- stateTVar (nextSequenceNum session) (\n -> (n, succ n))
    -- We only track the sequence number of requests for which retries
    -- are problematic.
    when (tracking == Tracked) $ modifyTVar' (outstanding session) (Set.insert nextSeqNum)
    (nextSeqNum,) <$> lowestUnacknowledgedSequenceNum session

  pure
    ( seqNum,
      Request
        { requestId = session.channel.implementation.implMakeRequestId (sessionId session) seqNum,
          requestOriginator = session.channel.node,
          requestOldestOutstanding = oldestOutstanding,
          requestPayload = payload
        }
    )

data SessionError
  = -- | No response within the time limit.
    Timeout
  | -- | No leader could be found within the time or retry limit.
    NoKnownLeader
  | -- | This session is expired; either its ID has been re-used,
    -- or no heartbeat was received by the cluster for too long.
    --
    -- Once a 'SessionExpired' has been received, all future
    -- requests will receive the same answer. The current session
    -- should be closed, and a new one should be opened.
    ExpiredSession SessionId
  | -- | Monitoring of the state failed: it can't be guaranteed that every
    -- state transition has been observed
    MonitorFailed
  deriving (Eq, Show, Ord)

instance Exception SessionError

-- | Why a stream has no more results
data StreamError
  = StreamSessionError SessionError
  | -- | The stream has been stopped with 'stopStream'
    StreamIsStopped
  deriving (Eq, Show, Ord)

instance Exception StreamError

data UnexpectedResponse = UnexpectedResponse
  deriving (Eq, Show)

instance Exception UnexpectedResponse

-- | Thrown by 'sendRequest' when the 'PendingRequest' is no longer
-- outstanding.
--
-- This exception is not exported because it should be
-- unrecoverable; don't mess with the fabric of reality.
data RequestReleased = RequestReleased
  deriving (Eq, Show)

instance Exception RequestReleased

-- | A request that the cluster has not yet answered, and that can be retried.
-- See 'withRequest'.
data PendingRequest s id node request response m
  = PendingRequest
  { pendingSession :: Session id node request response m,
    pendingSeqNum :: !SequenceNum,
    pendingRequest :: Request id node request,
    -- This is a bit weird, but the 'released' flag prevents someone
    -- from forking a thread inside 'withRequest' and re-using
    -- a pending request. This is admittedly incredibly paranoid, but
    -- I don't want someone to be able to mis-use this.
    pendingReleased :: !(TVar m Bool)
  }

-- | Create a request of type 'PendingRequest', and run an action with it. The only
-- useful action is 'sendRequest', but you may choose to implement your own retry
-- logic by calling 'sendRequest' multiple times.
--
-- To prevent requests being duplicated by the cluster, the 'PendingRequest' needs
-- to be appropriately cleaned up when 'withRequest' returns.
withRequest ::
  (MonadSTM m, MonadMask m) =>
  Session id node request response m ->
  RequestPayload request ->
  (forall s. PendingRequest s id node request response m -> m a) ->
  m a
withRequest session payload =
  bracket acquire release
  where
    acquire = do
      released <- newTVarIO False
      -- Control messages are safe to retry
      let tracking = maybe Untracked (const Tracked) (Messaging.request payload)
      (seqNum, req) <- newRequest session tracking payload
      pure $
        PendingRequest
          { pendingSession = session,
            pendingSeqNum = seqNum,
            pendingRequest = req,
            pendingReleased = released
          }

release :: (MonadSTM m) => PendingRequest s id node request response m -> m ()
release pending = atomically $ do
  writeTVar pending.pendingReleased True
  modifyTVar' pending.pendingSession.outstanding (Set.delete pending.pendingSeqNum)

-- | Send a pending request to a Raft cluster.
--
-- This function follows redirects; if the leader has changed since
-- the last request, 'sendRequest' will detect this and follow
-- the redirect, until the timeout expires. Once a result is received,
-- the request is no longer outstanding, and cannot be sent again.
sendRequest ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  PendingRequest s id node request response m ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  -- | Destination. If @Nothing@, the request will
  -- be sent to the leader. Otherwise, send to the node directly.
  Maybe node ->
  m (Either SessionError response)
sendRequest pending timeout mContact = do
  released <- readTVarIO pending.pendingReleased
  when released $ throwIO RequestReleased

  let session = pending.pendingSession
  requestWithin session.channel timeout mContact pending.pendingRequest $ \case
    ResponsePayload resp -> Right resp <$ release pending
    SessionExpired -> pure $ Left (ExpiredSession (sessionId session))
    _ -> throwIO UnexpectedResponse

-- | Send a request which is safe to repeat, and wait for its result for as long
-- as it takes. This is meant for monitors.
--
-- The request is sent again to any new leader, including after periods where
-- no leader is known, and by 'heartbeat' if the leader doesn't know about it.
awaitResult ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Session id node request response m ->
  -- | Request, given the progress that has already been reported
  (Maybe LogIndex -> request) ->
  m (Either SessionError response)
awaitResult session mkPayload = do
  (seqNum, req) <- newRequest session Untracked (RequestPayload (mkPayload Nothing))
  let reqId = req.requestId
      progress = session.channel.monitorProgress
      -- Every attempt resumes from the latest progress we know of
      resumeFrom upTo = req {requestPayload = RequestPayload (mkPayload upTo)}
      resume =
        readTVarIO progress <&> \monitors ->
          resumeFrom (Map.lookup reqId monitors >>= monitorUpTo)
      chan = session.channel

      -- A single attempt, which is abandoned if the session learns of a new
      -- leader, since that leader doesn't know about our request
      attempt contact = do
        leaderBefore <- readTVarIO chan.leader
        let target = fromMaybe leaderBefore contact
            newLeader = do
              current <- readTVar chan.leader
              check (current /= leaderBefore && current /= target)
        request <- resume
        roundTrip chan target request newLeader >>= \case
          Left () -> pure Resend
          Right response -> onResponse chan target accept response

      accept = \case
        ResponsePayload resp -> pure $ Right resp
        MonitorHistoryLost -> pure $ Left MonitorFailed
        SessionExpired -> pure $ Left (ExpiredSession (sessionId session))
        _ -> throwIO UnexpectedResponse

      subscribe = do
        noDeadline <- newTVarIO False
        followRedirects chan.implementation noDeadline Nothing attempt >>= \case
          -- There may be an election going on. We must not give up, as a new
          -- request would not know about the progress of this one
          Left NoKnownLeader -> threadDelay 100_000 >> subscribe
          result -> pure result
  bracket
    (atomically $ modifyTVar' progress (Map.insert reqId (Monitor seqNum Nothing resumeFrom Nothing)))
    (\_ -> atomically $ modifyTVar' progress (Map.delete reqId))
    (const subscribe)

-- | Handle to a streaming monitor. Use 'nextResults' to block until
-- results are available, and 'stopStream' to, well, stop the stream.
data Stream m response
  = Stream
  { streamQueue :: TQueue m response,
    streamEnd :: TVar m (Maybe StreamError),
    streamDeregister :: m ()
  }

-- | Pull results from the stream. 'nextResults' will block until either at least
-- one response has been received, or an error is surfaced.
nextResults :: (MonadSTM m) => Stream m response -> m (Either StreamError (NonEmpty response))
nextResults s =
  atomically $
    flushTQueue s.streamQueue >>= \case
      result : results -> pure $ Right (result :| results)
      [] -> readTVar s.streamEnd >>= maybe retry (pure . Left)

-- | Stop a stream. Results already received can still be read with 'nextResults'.
stopStream :: Stream m response -> m ()
stopStream = streamDeregister

-- | Register a streaming monitor, and wait for the cluster to acknowledge it.
--
-- Results are collected in the background, until 'stopStream' is called.
stream ::
  (MonadSTM m, MonadMask m, Ord id) =>
  Session id node request response m ->
  -- | Request, given the progress that has already been reported
  (Maybe LogIndex -> request) ->
  m (Either SessionError (Stream m response))
stream session mkPayload = do
  (seqNum, req) <- newRequest session Untracked (RequestPayload (mkPayload Nothing))
  queue <- newTQueueIO
  end <- newTVarIO Nothing
  let chan = session.channel
      reqId = req.requestId
      resumeFrom upTo = req {requestPayload = RequestPayload (mkPayload upTo)}
      deregister = atomically $ modifyTVar' chan.monitorProgress (Map.delete reqId)
      stop = do
        -- An earlier error takes precedence
        atomically (modifyTVar' end (<|> Just StreamIsStopped)) >> deregister
        cancelMonitor chan reqId

      subscribe = do
        atomically $ modifyTVar' chan.monitorProgress (Map.insert reqId (Monitor seqNum Nothing resumeFrom (Just (queue, end))))
        resumeStream chan reqId
        atomically $ do
          monitors <- readTVar chan.monitorProgress
          case Map.lookup reqId monitors >>= monitorUpTo of
            Just _ -> pure $ Right (Stream queue end stop)
            Nothing ->
              readTVar end >>= \case
                Just (StreamSessionError err) -> pure $ Left err
                _ -> retry

  result <- subscribe `onException` deregister
  either (const deregister) (const (pure ())) result
  pure result

-- | Ask the current leader to (re-)register a stream
resumeStream :: (MonadSTM m, Ord id) => Channel id node request response m -> id -> m ()
resumeStream chan reqId = do
  (target, monitors) <- atomically ((,) <$> readTVar chan.leader <*> readTVar chan.monitorProgress)
  for_ (Map.lookup reqId monitors) $ \monitor ->
    chan.implementation.implSendRequest target (monitor.monitorResume monitor.monitorUpTo)

cancelMonitor :: (MonadSTM m) => Channel id node request response m -> id -> m ()
cancelMonitor chan reqId = do
  target <- readTVarIO chan.leader
  chan.implementation.implSendRequest target (Request reqId chan.node 0 CancelMonitor)

-- | Handle a response which concerns a stream. Returns 'False' if it doesn't.
receiveStream ::
  (MonadFork m, MonadTimer m, Ord id, MonadAsync m) =>
  Channel id node request response m ->
  Response id node response ->
  m Bool
receiveStream chan resp@(Response reqId _ payload) = do
  monitors <- readTVarIO chan.monitorProgress
  case (Map.lookup reqId monitors, payload) of
    (Just monitor@Monitor {monitorStream = Just (queue, end)}, _) -> do
      observe chan resp
      case payload of
        StreamPayload previous ix result -> do
          let upTo = monitor.monitorUpTo
              -- We have everything up to where this item starts
              contiguous = maybe (isNothing upTo) (\p -> Just p <= upTo) previous
          -- 'recvLoop' is the only writer of the progress of streams
          if contiguous
            then
              -- Anything else is a duplicate, e.g. replayed by a new leader
              when (upTo < Just ix) $ atomically $ do
                current <- readTVar chan.monitorProgress
                -- The stream may have been stopped in the meantime
                when (Map.member reqId current) $ do
                  writeTVar chan.monitorProgress (Map.adjust (advanceTo (Just ix)) reqId current)
                  traverse_ (writeTQueue queue) result
            -- We have missed some items
            else when (isJust previous) $ resumeStream chan reqId
        NotLeader _ -> void $ async $ do
          threadDelay 100_000
          resumeStream chan reqId
        MonitorHistoryLost -> atomically $ do
          writeTVar end (Just (StreamSessionError MonitorFailed))
          modifyTVar' chan.monitorProgress (Map.delete reqId)
        _ -> pure ()
      pure True
    -- The stream was stopped, but the leader doesn't know about it
    (Nothing, StreamPayload {}) -> do
      observe chan resp
      cancelMonitor chan reqId
      pure True
    -- Response isn't associated with a stream
    _ -> pure False

heartbeat ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Session id node request response m ->
  Microseconds ->
  m (Either SessionError ())
heartbeat session timeout = do
  (_, req) <- newRequest session Untracked Heartbeat
  let chan = session.channel
  requestWithin chan timeout Nothing req $ \case
    -- The cluster view is updated in 'roundTrip'
    HeartbeatEcho _ listed -> do
      -- The leader may have forgotten a monitor, e.g. if its result was lost on the way to us
      -- due to a network partition.
      (target, monitors) <- atomically ((,) <$> readTVar chan.leader <*> readTVar chan.monitorProgress)
      for_ monitors $ \monitor ->
        unless (Map.member monitor.monitorSeqNum listed) $
          chan.implementation.implSendRequest target (monitor.monitorResume monitor.monitorUpTo)
      pure $ Right ()
    SessionExpired -> pure $ Left (ExpiredSession (sessionId session))
    _ -> throwIO UnexpectedResponse

requestWithin ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Channel id node request response m ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  -- | Destination. If @Nothing@, the request will be sent to the leader
  Maybe node ->
  Request id node request ->
  (ResponsePayload node response -> m (Either SessionError a)) ->
  m (Either SessionError a)
requestWithin chan timeout mContact req accept = do
  expired <- registerDelay (fromIntegral timeout)
  followRedirects chan.implementation expired mContact $ \contact -> do
    target <- maybe (readTVarIO chan.leader) pure contact
    roundTrip chan target req (readTVar expired >>= check) >>= \case
      Left () -> pure $ Finished (Left Timeout)
      Right response -> onResponse chan target accept response

roundTrip ::
  (MonadSTM m, MonadMask m, Ord id) =>
  Channel id node request response m ->
  node ->
  Request id node request ->
  STM m interrupt ->
  m (Either interrupt (Response id node response))
roundTrip chan target req interrupt = do
  outcome <-
    bracket
      (register req.requestId)
      (\_ -> deregister req.requestId)
      ( \resultVar -> do
          chan.implementation.implSendRequest target req
          atomically $
            (Right <$> readTMVar resultVar) `orElse` (Left <$> interrupt)
      )
  outcome <$ traverse_ (observe chan) outcome
  where
    register reqId = atomically $ do
      resultVar <- newEmptyTMVar
      modifyTVar' chan.mailbox (Map.insert reqId resultVar)
      pure resultVar

    deregister reqId =
      atomically $
        modifyTVar' chan.mailbox (Map.delete reqId)

data Attempt node a
  = Finished (Either SessionError a)
  | Redirected (Maybe node)
  | Resend

onResponse ::
  (MonadSTM m, Ord node) =>
  Channel id node request response m ->
  node ->
  (ResponsePayload node response -> m (Either SessionError a)) ->
  Response id node response ->
  m (Attempt node a)
onResponse chan target accept (Response _ mLeader payload) = case payload of
  NotLeader _
    -- The leader has already been updated by 'observe'
    | Just _ <- mLeader -> pure $ Redirected Nothing
    | otherwise -> do
        ClusterView _ clusterConfig <- readTVarIO chan.clusterView
        let potentialContacts = allNodes clusterConfig
        -- We loop through potential contacts deterministically by looking up the
        -- next larger node in the set, starting from the node we just asked.
        --
        -- It could be that 'target' is the largest, in which case we need to
        -- loop back to the minimum node with <|>
        pure $ case Set.lookupGT target potentialContacts <|> Set.lookupMin potentialContacts of
          Nothing -> Finished (Left NoKnownLeader)
          Just next -> Redirected (Just next)
  _ -> Finished <$> accept payload

followRedirects ::
  (MonadTimer m) =>
  SessionImplementation id node request response m ->
  TVar m Bool ->
  Maybe node ->
  (Maybe node -> m (Attempt node a)) ->
  m (Either SessionError a)
followRedirects impl deadline mContact attempt = go defaultRetryStatus mContact
  where
    go status contact =
      attempt contact >>= \case
        Finished result -> pure result
        Resend -> go status Nothing
        Redirected next ->
          pauseFor impl status deadline >>= \case
            Proceed status' -> go status' next
            DeadlineReached -> pure $ Left (maybe Timeout (const NoKnownLeader) next)
            PolicyExhausted -> pure $ Left NoKnownLeader

-- | Learn from a response about who the leader is, and the cluster view.
observe ::
  (MonadSTM m) =>
  Channel id node request response m ->
  Response id node response ->
  m ()
observe chan (Response _ mClusterLeader payload) = atomically $ do
  traverse_ (writeTVar chan.leader) mClusterLeader
  traverse_ updateClusterView (mClusterView payload)
  where
    -- The internal cluster view reference is only updated if the new cluster view
    -- is at least as recent as the current cluster view
    updateClusterView newClusterView@(ClusterView newConfigIx _) = do
      ClusterView configIx _ <- readTVar chan.clusterView
      -- Compare-and-swap of cluster view
      when
        (newConfigIx >= configIx)
        (writeTVar chan.clusterView newClusterView)

    mClusterView (SessionRegistered _ cv) = Just cv
    mClusterView (HeartbeatEcho cv _) = Just cv
    mClusterView (NotLeader cv) = Just cv
    mClusterView SessionExpired = Nothing
    mClusterView (ResponsePayload {}) = Nothing
    mClusterView (MonitorPending {}) = Nothing
    mClusterView MonitorHistoryLost = Nothing
    mClusterView (StreamPayload {}) = Nothing

-- Differentiating between an exhausted retry policy and a timeout.
data Pause
  = Proceed !RetryStatus
  | PolicyExhausted
  | DeadlineReached

pauseFor ::
  (MonadTimer m) =>
  SessionImplementation id node request response m ->
  RetryStatus ->
  TVar m Bool ->
  m Pause
pauseFor impl status deadline = do
  alreadyReached <- readTVarIO deadline
  if alreadyReached
    then pure DeadlineReached
    else
      applyPolicy impl.implRetryPolicy status >>= \case
        Nothing -> pure PolicyExhausted
        Just status' -> do
          wake <- registerDelay (fromMaybe 0 status'.rsPreviousDelay)
          timedOut <-
            atomically $
              (False <$ (readTVar wake >>= check))
                `orElse` (True <$ (readTVar deadline >>= check))
          pure $ if timedOut then DeadlineReached else Proceed status'
