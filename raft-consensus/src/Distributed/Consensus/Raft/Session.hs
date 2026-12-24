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

    -- ** Configuration
    SessionImplementation (..),
    randomNonce,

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
    TVar,
    atomically,
    check,
    modifyTVar',
    newEmptyTMVar,
    newTVarIO,
    orElse,
    readTMVar,
    readTVar,
    readTVarIO,
    stateTVar,
    takeTMVar,
    tryPutTMVar,
    writeTVar,
  )
import Control.Exception (Exception)
import Control.Monad (forever, void, when, (>=>))
import Control.Monad.Class.MonadAsync (MonadAsync, link, withAsync)
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadThrow (MonadMask, MonadThrow (throwIO), bracket)
import Control.Monad.Class.MonadTimer (MonadTimer, registerDelay, threadDelay)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Retry (RetryPolicyM, RetryStatus (..), applyPolicy, constantDelay, defaultRetryStatus)
import Data.Foldable (traverse_)
import Data.Functor ((<&>))
import Data.List.NonEmpty (NonEmpty)
import qualified Data.List.NonEmpty as NonEmpty
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe)
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft.Domain (ClusterConfiguration (Simple), ClusterView (ClusterView), Nonce, SequenceNum, SessionId, allNodes)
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
    implRetryPolicy :: RetryPolicyM m
  }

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

  let recvLoop = forever $ do
        implReceiveResponse impl >>= \resp -> do
          atomically $ do
            readTVar chan.mailbox
              -- Using 'tryPutTMVar' here in case a response is duplicated
              >>= traverse_ (void . (`tryPutTMVar` resp))
                . Map.lookup (responseRequestId resp)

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
    let heartbeatLoop = forever $ do
          threadDelay 30_000_000
          void $ heartbeat session 30_000_000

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

          attempt status =
            exchange chan (throwIO UnexpectedResponse) 1_000_000 Nothing req >>= \case
              -- Note that 'exchange' will already have updated the ClusterView
              -- so we don't need to worry about it here
              Right (_, SessionRegistered sid _) -> pure sid
              Right _ -> throwIO UnexpectedResponse
              Left err@Timeout -> retryOr err status
              Left err@NoKnownLeader -> retryOr err status
              Left err -> throwIO err

          retryOr err status =
            pauseFor chan.implementation status Nothing >>= \case
              Proceed status' -> attempt status'
              _ -> throwIO err
      attempt defaultRetryStatus

data Channel id node request response m
  = Channel
  { node :: !node,
    leader :: !(TVar m node),
    clusterView :: !(TVar m (ClusterView node)),
    implementation :: SessionImplementation id node request response m,
    mailbox :: TVar m (Map id (TMVar m (Response id node response)))
  }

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
  deriving (Eq, Show, Ord)

instance Exception SessionError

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
  exchange session.channel (pure (ExpiredSession (sessionId session))) timeout mContact pending.pendingRequest >>= \case
    Right (_, ResponsePayload resp) -> Right resp <$ release pending
    Right _ -> throwIO UnexpectedResponse
    Left err -> pure $ Left err

-- | Send a request which is safe to repeat, and wait for its result for as long
-- as it takes.
awaitResult ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Session id node request response m ->
  -- | How long to wait for a response before sending the request again
  Microseconds ->
  request ->
  m (Either SessionId response)
awaitResult session resendAfter payload = do
  (_, req) <- newRequest session Untracked (RequestPayload payload)
  let chan = session.channel

  -- The mailbox stays registered for the whole wait, such that a response
  -- which arrives between two sends isn't lost
  bracket (register chan req.requestId) (\_ -> deregister chan req.requestId) $ \inbox -> do
    let attempt status lastProbe contact = do
          target <- maybe (readTVarIO chan.leader) pure contact
          chan.implementation.implSendRequest target req

          silence <- registerDelay (fromIntegral resendAfter)
          received <-
            atomically $
              (Just <$> takeTMVar inbox)
                `orElse` (Nothing <$ (readTVar silence >>= check))

          case received of
            Nothing -> probe status lastProbe target
            Just resp ->
              observe chan resp >> case responsePayload resp of
                ResponsePayload result -> pure $ Right result
                SessionExpired -> pure $ Left (sessionId session)
                NotLeader _ -> do
                  status' <-
                    pauseFor chan.implementation status Nothing >>= \case
                      Proceed next -> pure next
                      _ -> defaultRetryStatus <$ threadDelay (fromIntegral resendAfter)
                  case responseClusterLeader resp of
                    -- 'observe' has updated the leader
                    Just _ -> attempt status' lastProbe Nothing
                    Nothing -> probe status' lastProbe target
                _ -> throwIO UnexpectedResponse

        -- Cycle through nodes independently of who we think the leader is,
        -- such that every node is eventually asked
        probe status lastProbe target = do
          ClusterView _ clusterConfig <- readTVarIO chan.clusterView
          let nodes = allNodes clusterConfig
              next = fromMaybe target (Set.lookupGT lastProbe nodes <|> Set.lookupMin nodes)
          attempt status next (Just next)

    firstLeader <- readTVarIO chan.leader
    attempt defaultRetryStatus firstLeader Nothing

heartbeat ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Session id node request response m ->
  Microseconds ->
  m (Either SessionError ())
heartbeat session timeout =
  newRequest session Untracked Heartbeat
    >>= exchange session.channel (pure (ExpiredSession (sessionId session))) timeout Nothing . snd
    >>= \case
      -- Cluster view is updated in 'exchange'
      Right (_, HeartbeatEcho _newClusterView) -> pure $ Right ()
      Right _ -> throwIO UnexpectedResponse
      Left err -> pure $ Left err

-- | Foundational messaging function.
--
-- On response, 'exchange' takes care of a few different things, including:
--
-- * Updating the leader node
-- * Updating the cluster view
--
-- 'exchange' follows redirects in case the responder knows who the leader is.
-- Otherwise, 'exchange' will deterministically cycle nodes in our
-- most recent cluster view to find a leader.
exchange ::
  (MonadTimer m, MonadMask m, Ord id, Ord node) =>
  Channel id node request response m ->
  m SessionError ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  -- | Destination. If @Nothing@, the request will
  -- be sent to the leader. Otherwise, send to the node directly.
  Maybe node ->
  Request id node request ->
  m (Either SessionError (Maybe node, ResponsePayload node response))
exchange chan expiredError timeout mContact req@(Request reqId _ _ _) = do
  expired <- registerDelay (fromIntegral timeout)

  let attempt status contact = do
        target <- maybe (readTVarIO chan.leader) pure contact
        bracket
          (register chan reqId)
          (\_ -> deregister chan reqId)
          ( \resultVar -> do
              chan.implementation.implSendRequest target req
              atomically $
                (Just <$> readTMVar resultVar)
                  `orElse` (Nothing <$ (readTVar expired >>= check))
          )
          >>= traverse (\resp -> resp <$ observe chan resp)
          >>= \case
            Nothing -> pure $ Left Timeout
            Just (Response _ (Just _) (NotLeader _)) ->
              -- The leader will have been updated by 'updateLeader'
              pauseFor chan.implementation status (Just expired) >>= \case
                Proceed status' -> attempt status' Nothing
                DeadlineReached -> pure $ Left Timeout
                PolicyExhausted -> pure $ Left NoKnownLeader
            Just (Response _ Nothing (NotLeader _)) -> do
              ClusterView _ clusterConfig <- readTVarIO chan.clusterView
              let potentialContacts = allNodes clusterConfig

              case Set.lookupGT target potentialContacts <|> Set.lookupMin potentialContacts of
                -- We loop through potential contacts deterministically by looking up the
                -- next larger node in the set, starting from the node we just asked.
                --
                -- It could be that 'target' is the largest, in which case we need to
                -- loop back to the minimum node with <|>
                Nothing -> pure $ Left NoKnownLeader
                Just next ->
                  pauseFor chan.implementation status (Just expired) >>= \case
                    Proceed status' -> attempt status' (Just next)
                    _ -> pure $ Left NoKnownLeader
            Just (Response _ _ SessionExpired) -> Left <$> expiredError
            Just (Response _ mLeader payload) -> pure $ Right (mLeader, payload)

  attempt defaultRetryStatus mContact

-- | Learn from a response about who the leader is, and the cluster view.
observe ::
  (MonadSTM m) =>
  Channel id node request response m ->
  Response id node response ->
  m ()
observe chan (Response _ mClusterLeader payload) = do
  traverse_ (atomically . writeTVar chan.leader) mClusterLeader
  traverse_ updateClusterView (mClusterView payload)
  where
    -- The internal cluster view reference is only updated if the new cluster view
    -- is at least as recent as the current cluster view
    updateClusterView newClusterView@(ClusterView newConfigIx _) =
      atomically $ do
        ClusterView configIx _ <- readTVar chan.clusterView
        -- Compare-and-swap of cluster view
        when
          (newConfigIx >= configIx)
          (writeTVar chan.clusterView newClusterView)

    mClusterView (SessionRegistered _ cv) = Just cv
    mClusterView (HeartbeatEcho cv) = Just cv
    mClusterView (NotLeader cv) = Just cv
    mClusterView SessionExpired = Nothing
    mClusterView (ResponsePayload {}) = Nothing

register ::
  (MonadSTM m, Ord id) =>
  Channel id node request response m ->
  id ->
  m (TMVar m (Response id node response))
register chan reqId = atomically $ do
  resultVar <- newEmptyTMVar
  modifyTVar' chan.mailbox (Map.insert reqId resultVar)
  pure resultVar

deregister :: (MonadSTM m, Ord id) => Channel id node request response m -> id -> m ()
deregister chan reqId = atomically $ modifyTVar' chan.mailbox (Map.delete reqId)

-- Differentiating between an exhausted retry policy and a timeout.
data Pause
  = Proceed !RetryStatus
  | PolicyExhausted
  | DeadlineReached

pauseFor ::
  (MonadTimer m) =>
  SessionImplementation id node request response m ->
  RetryStatus ->
  Maybe (TVar m Bool) ->
  m Pause
pauseFor impl status mDeadline = do
  alreadyReached <- maybe (pure False) readTVarIO mDeadline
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
                `orElse` (True <$ maybe (check False) (readTVar >=> check) mDeadline)
          pure $ if timedOut then DeadlineReached else Proceed status'
