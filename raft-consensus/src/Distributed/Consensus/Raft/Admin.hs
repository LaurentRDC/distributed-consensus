{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- Manage a Raft cluster as an administrator.
--
-- === How to use this module
--
-- The key piece of information to use this module effectively is that
-- interactions are done in /sessions/. An admin starts a session
-- by calling 'withSession', and all requests originate from the
-- resulting 'AdminSession' handle.
--
-- This module is intended to be imported qualified; its exports
-- clash with the exports of "Distributed.Consensus.Raft.Client".
--
-- Try to keep sessions open as long as possible -- ideally for the length
-- of an admin's lifetime.
--
-- Administrators create requests from an 'AdminCommand' using 'withRequest'.
-- Requests are then sent using 'sendRequest'.
--
-- === Example
--
-- The example below runs against a mock cluster, which is a single node, @"n1"@.
--
-- To talk to a cluster, an administrator needs an 'AdminImplementation', which describes
-- how to send requests to the cluster, and how to receive its responses. In a real
-- application, this is where you plug in your networking layer; for this example,
-- @send@ and @recv@ are mocked:
--
-- >>> import Data.List.NonEmpty (NonEmpty (..))
-- >>> import qualified Distributed.Consensus.Raft.Admin as Admin
-- >>> import Distributed.Consensus.Raft.Admin (AdminCommand (..), AdminImplementation (..))
-- >>> :{
-- let impl = AdminImplementation
--       { sendAdminRequest = send,
--         receiveAdminResponse = recv,
--         generateAdminNonce = Admin.randomNonce,
--         adminRetryPolicy = Admin.defaultRetryPolicy
--       }
-- :}
--
-- All admin interactions are done through a session. The simplest way to interact with a
-- cluster is therefore to do the following, which asks the cluster for its current
-- configuration. Passing @Nothing@ as the last argument of 'sendRequest' sends the command
-- to the leader:
--
-- >>> :{
-- Admin.withSession "n1" ("n1" :| []) impl $ \session ->
--   Admin.withRequest session GetClusterConfiguration $ \req ->
--     Admin.sendRequest req 1000000 Nothing
-- :}
-- Right (ClusterConfigurationIs (Simple (fromList ["n1"])))
--
-- In practice, a session should be kept open as long as possible. Here's an example of
-- adding a node, @"n2"@, to the cluster, using two commands in the same session.
-- 'JoinCluster' is sent to the node which is joining, and its argument is a node
-- of the cluster to be joined. 'JoinInitiated' only means that the change was
-- started, so we ask for the cluster configuration afterwards to see the result:
--
-- >>> :{
-- Admin.withSession "n1" ("n1" :| []) impl $ \session -> do
--   let run target command = Admin.withRequest session command $ \req -> Admin.sendRequest req 1000000 target
--   (,) <$> run (Just "n2") (JoinCluster "n1") <*> run Nothing GetClusterConfiguration
-- :}
-- (Right JoinInitiated,Right (ClusterConfigurationIs (Simple (fromList ["n1","n2"]))))
module Distributed.Consensus.Raft.Admin
  ( -- * Interface
    withSession,
    AdminSession,

    -- ** Session information
    sessionId,
    lowestUnacknowledgedSequenceNum,
    setLeader,

    -- ** Requests
    withRequest,
    AdminPendingRequest,
    sendRequest,
    SessionError (..),

    -- ** Configuration
    AdminImplementation (..),
    RetryPolicyM,
    defaultRetryPolicy,
    randomNonce,

    -- ** Messaging
    AdminRequest,
    Request (..),
    RequestPayload (..),
    AdminResponse,
    Response (..),
    ResponsePayload (..),

    -- * Other exports
    SessionId (..),
    Nonce (..),
    SequenceNum,
    Microseconds,
    ClusterConfiguration (..),
    AdminRequestId (..),
    AdminCommand (..),
    AdminCommandResult (..),
  )
where

import Control.Concurrent.Class.MonadSTM
  ( MonadSTM,
    STM,
  )
import Control.Monad.Class.MonadAsync (MonadAsync)
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadThrow (MonadMask)
import Control.Monad.Class.MonadTimer (MonadTimer)
import Data.List.NonEmpty (NonEmpty)
import Distributed.Consensus.Raft.Domain
  ( ClusterConfiguration (..),
    Nonce (..),
    SequenceNum,
    SessionId (..),
  )
import Distributed.Consensus.Raft.Domain.Admin
  ( AdminCommand (..),
    AdminCommandResult (..),
    AdminRequest,
    AdminRequestId (..),
    AdminResponse,
  )
import Distributed.Consensus.Raft.Session
  ( Request (..),
    RequestPayload (..),
    Response (..),
    ResponsePayload (..),
    RetryPolicyM,
    Session,
    SessionError (..),
    SessionImplementation (..),
    defaultHeartbeatInterval,
    defaultRetryPolicy,
    randomNonce,
  )
import qualified Distributed.Consensus.Raft.Session as Session
import Distributed.Consensus.Raft.Timer (Microseconds)

-- $setup
-- >>> import Control.Concurrent.Chan (Chan, newChan, readChan, writeChan)
-- >>> import Data.IORef (modifyIORef', newIORef, readIORef)
-- >>> import qualified Data.Set as Set
-- >>> import Distributed.Consensus.Raft (ClusterView (..))
-- >>> import qualified Distributed.Consensus.Raft.Admin as Admin
-- >>> import Distributed.Consensus.Raft.Admin (AdminCommand (..), AdminCommandResult (..), ClusterConfiguration (..), Request (..), RequestPayload (..), Response (..), ResponsePayload (..), SessionId (..))
--
-- >>> inbox <- newChan :: IO (Chan (Admin.AdminResponse String))
-- >>> members <- newIORef (Set.fromList ["n1"])
-- >>> let view = ClusterView 0 (Simple (Set.fromList ["n1"]))
-- >>> :{
-- let reply node req = case requestPayload req of
--       RegisterSession _ -> pure (SessionRegistered (SessionId 0 1) view)
--       Heartbeat -> pure (HeartbeatEcho view mempty)
--       RequestPayload command -> ResponsePayload <$> case command of
--         JoinCluster _ -> JoinInitiated <$ modifyIORef' members (Set.insert node)
--         LeaveCluster -> LeaveInitiated <$ modifyIORef' members (Set.delete node)
--         GetClusterConfiguration -> ClusterConfigurationIs . Simple <$> readIORef members
--         ShutDown -> pure ShutdownInitiated
--     send node req = reply node req >>= writeChan inbox . Response (requestId req) (Just "n1")
--     recv = readChan inbox
-- :}

-- | Implementation of communication between an administrator and a cluster.
--
-- Besides the requests you create with 'withRequest', a session
-- sends requests with a 'Heartbeat' payload to the leader periodically.
--
-- See the @raft-consensus-distributed-process@ package for an example
-- implementation for the Cloud Haskell ecosystem.
data AdminImplementation node m = AdminImplementation
  { -- | Send an admin request to a node.
    sendAdminRequest :: node -> AdminRequest node -> m (),
    -- | Receive the next admin response, from any node. This should block until
    -- a response is available.
    receiveAdminResponse :: m (AdminResponse node),
    -- | Generate a globally-unique nonce.
    --
    -- See 'randomNonce' for a good default implementation if
    -- the underlying monad @m@ supports IO.
    generateAdminNonce :: m Nonce,
    -- | Retrying policy for admin requests. This retrying mechanism
    -- only apply within the timeout window of 'sendRequest'.
    --
    -- See 'defaultRetryPolicy' for a default implementation.
    --
    -- @since 0.3.0.0
    adminRetryPolicy :: RetryPolicyM m
  }

adminToSessionImplementation ::
  AdminImplementation node m ->
  SessionImplementation
    AdminRequestId
    node
    (AdminCommand node)
    (AdminCommandResult node)
    m
adminToSessionImplementation adminImpl =
  SessionImplementation
    { implSendRequest = adminImpl.sendAdminRequest,
      implReceiveResponse = adminImpl.receiveAdminResponse,
      implGenerateNonce = adminImpl.generateAdminNonce,
      implMakeRequestId = AdminRequestId,
      implMakeRegistrationId = AdminRegistrationId,
      implRetryPolicy = adminImpl.adminRetryPolicy,
      implHeartbeatInterval = defaultHeartbeatInterval
    }

-- | Open an admin session, and run an action with a handle to that session.
--
-- It is safe to use the 'AdminSession' from several threads concurrently.
--
-- The typical way you would use 'withSession' is like so:
--
-- @
-- 'withSession' self seeds impl $ \\session ->
--     'withRequest' session 'ShutDown' $ \\req -> do
--         let go = do
--                 result <- 'sendRequest' req 1_000_000 (Just nodeToShutDown)
--                 case result of
--                     Left _ -> go
--                     Right r -> pure r
--
--         go
-- @
withSession ::
  ( MonadAsync m,
    MonadFork m,
    MonadMask m,
    MonadTimer m,
    Ord node
  ) =>
  -- | self identification
  node ->
  -- | Nodes of the cluster to contact. The leader is found automatically
  -- from the responses of the cluster.
  NonEmpty node ->
  AdminImplementation node m ->
  (AdminSession node m -> m b) ->
  m b
withSession self seeds impl f = do
  Session.withSession self seeds (adminToSessionImplementation impl) (f . AdminSession)

-- | Handle to an open admin session. See 'withSession'.
newtype AdminSession node m = AdminSession (Session AdminRequestId node (AdminCommand node) (AdminCommandResult node) m)

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
sessionId :: AdminSession node m -> SessionId
sessionId (AdminSession session) = Session.sessionId session

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: (MonadSTM m) => AdminSession node m -> STM m SequenceNum
lowestUnacknowledgedSequenceNum (AdminSession session) = Session.lowestUnacknowledgedSequenceNum session

-- | Force-set a leader to this session.
--
-- This only tells the session where to send its next request. The session
-- already follows redirects and searches the cluster when no leader is known,
-- so this is rarely needed: it is useful if you know something the cluster
-- does not, for example from outside the cluster.
setLeader :: (MonadSTM m) => AdminSession node m -> node -> m ()
setLeader (AdminSession session) = Session.setLeader session

-- | An administrative request prior to a response.
newtype AdminPendingRequest s node m
  = AdminPendingRequest (Session.PendingRequest s AdminRequestId node (AdminCommand node) (AdminCommandResult node) m)

-- | Create a request to run an administrative command, and run an action which
-- may send it, possibly several times. The only useful thing you
-- can do with an 'AdminPendingRequest' is to call 'sendRequest', but you have control
-- over retrying.
--
-- @since 0.3.0.0
withRequest ::
  (MonadSTM m, MonadMask m) =>
  AdminSession node m ->
  AdminCommand node ->
  (forall s. AdminPendingRequest s node m -> m a) ->
  m a
withRequest (AdminSession session) command f =
  Session.withRequest session (RequestPayload command) (f . AdminPendingRequest)

-- | Send an administrative request to a Raft cluster once, and wait for its result.
--
-- If the target node is @Nothing@, the request follows redirects if the leader has changed.
-- Retrying may continue until the timeout expires, according to the retry policy of 'AdminImplementation'.
--
-- If the request times out, you may call 'sendRequest' again with the same request.
-- Once a result is received, the request cannot be sent again.
--
-- Note that 'JoinInitiated' and 'LeaveInitiated' only mean that the change
-- was started; send 'GetClusterConfiguration' to see whether it took effect.
sendRequest ::
  (MonadTimer m, MonadMask m, Ord node) =>
  AdminPendingRequest s node m ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  -- | Node to command. If @Nothing@, the command is sent to
  -- the leader of the cluster
  Maybe node ->
  m
    ( Either
        SessionError
        (AdminCommandResult node)
    )
sendRequest (AdminPendingRequest pending) = Session.sendRequest pending
