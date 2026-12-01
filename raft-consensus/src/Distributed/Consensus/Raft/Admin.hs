{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE TemplateHaskell #-}
{-# LANGUAGE TupleSections #-}

-- I like <&>
{- HLINT ignore "Functor law" -}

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
-- by calling 'withAdminSession', and all requests will have to originate
-- from within.
--
-- Try to keep sessions open as long as possible -- ideally for the length
-- of an admin's lifetime.
--
-- Administrators create requests using 'leaveCluster', 'joinCluster', or other builders.
-- Requests are then sent using 'sendAdminCommand'. Interacting with a cluster may
-- require retrying or redirecting requests; reuse requests as much as possible.
-- To keep the implementation flexible, retrying and redirecting is something
-- you need to do yourself.
module Distributed.Consensus.Raft.Admin
  ( -- * Interface
    withAdminSession,
    AdminSession,

    -- ** Session information
    lowestUnacknowledgedSequenceNum,

    -- ** Creating commands
    leaveCluster,
    joinCluster,
    getClusterConfiguration,
    shutDown,

    -- ** Sending commands
    sendAdminCommand,
    AdminError (..),

    -- ** Configuration
    AdminImplementation (..),

    -- * Other exports
    SessionId,
    sessionId,
    SequenceNum,
    Microseconds,
    AdminRequest,
    AdminPayload (..),
    Request (..),
    AdminResponse,
    Response (..),
    AdminCommand (..),
    AdminCommandResult (..),
  )
where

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
    stateTVar,
    tryPutTMVar,
  )
import Control.Monad (forever, void)
import Control.Monad.Class.MonadAsync (MonadAsync, link, withAsync)
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadThrow (MonadMask, bracket)
import Control.Monad.Class.MonadTimer (MonadTimer, registerDelay)
import Data.Foldable (traverse_)
import Data.Functor ((<&>))
import Data.Map (Map)
import qualified Data.Map.Strict as Map
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft.Domain (SequenceNum, SessionId, sessionId)
import Distributed.Consensus.Raft.Domain.Admin
  ( AdminCommand (..),
    AdminCommandResult (..),
    AdminPayload (..),
    AdminRequest,
    AdminRequestId (MkAdminRequestId),
    AdminResponse,
  )
import Distributed.Consensus.Raft.Messaging (Request (..), Response (..))
import Distributed.Consensus.Raft.Timer (Microseconds)
import Lens.Micro.Platform (makeLenses)

-- | Implementation of communication between an administrator and a cluster.
--
-- See the @raft-consensus-distributed-process@ package for an example
-- implementation for the Cloud Haskell ecosystem.
data AdminImplementation node m = AdminImplementation
  { -- | Send an admin request to a node.
    sendAdminRequest :: node -> AdminRequest node -> m (),
    -- | Receive the next admin response.
    receiveAdminResponse :: m (AdminResponse node),
    -- | Generate a globally-unique session ID.
    generateSessionId :: node -> m SessionId
  }

-- | Open an admin session, and run an action with a runner for that session.
--
-- It is safe to use the runner from several threads concurrently.
--
-- The typical way you would use 'withAdminSession' is like so:
--
-- @
-- 'withAdminSession' nodeId $ \\run -> do
--     req <- run 'shutDown'
--
--     let go serverNode =
--             run ('sendAdminCommand' 1000000 serverNode req) >>= \case
--                Left _ -> go serverNode -- infinite retries
--                Right resp -> pure resp
--
--     go lastKnownLeader
-- @
--
-- In practice, 'withAdminSession' is usually run in its own thread,
-- and requests are sent over to that thread using e.g. a 'TQueue'.
withAdminSession ::
  ( MonadAsync m,
    MonadFork m,
    MonadMask m
  ) =>
  -- | self identification
  node ->
  AdminImplementation node m ->
  (AdminSession node m -> m b) ->
  m b
withAdminSession self impl withSession = do
  session <-
    MkAdminSession self
      <$> generateSessionId impl self
      <*> pure impl
      <*> newTVarIO 0
      <*> newTVarIO mempty
      <*> newTVarIO mempty

  let recvLoop = forever $ do
        receiveAdminResponse impl >>= \resp -> do
          atomically $ do
            readTVar (mailbox session)
              -- Using 'tryPutTMVar' here in case a response is duplicated
              >>= traverse_ (void . (`tryPutTMVar` responsePayload resp))
                . Map.lookup (responseRequestId resp)

  withAsync recvLoop $ \thread -> do
    link thread
    withSession session

data AdminSession node m
  = MkAdminSession
  { node :: !node,
    currentSessionId :: !SessionId,
    implementation :: AdminImplementation node m,
    nextSequenceNum :: TVar m SequenceNum,
    outstanding :: !(TVar m (Set SequenceNum)),
    mailbox :: TVar m (Map AdminRequestId (TMVar m (AdminCommandResult node)))
  }

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: (MonadSTM m) => AdminSession node m -> STM m SequenceNum
lowestUnacknowledgedSequenceNum session =
  readTVar (outstanding session)
    <&> Set.lookupMin
    >>= maybe (readTVar (nextSequenceNum session)) pure

makeLenses ''AdminImplementation

data AdminError node
  = AdminNotLeader !(Maybe node)
  | Timeout
  | UnexpectedAdminResponse
  deriving (Eq, Show)

newCommand ::
  (MonadSTM m) =>
  AdminSession node m ->
  AdminCommand node ->
  m (AdminRequest node)
newCommand session entry = do
  (seqNum, oldestOutstanding) <- atomically $ do
    nextSeqNum <- stateTVar (nextSequenceNum session) (\n -> (n, succ n))
    modifyTVar' (outstanding session) (Set.insert nextSeqNum)
    (nextSeqNum,) <$> lowestUnacknowledgedSequenceNum session

  pure $
    MkRequest
      { requestId = MkAdminRequestId (currentSessionId session) seqNum,
        requestOriginator = node session,
        requestPayload =
          MkAdminPayload
            { apCommand = entry,
              apOldestOutstandingSequenceNum = oldestOutstanding
            }
      }

-- | Command that a node join a Raft cluster.
--
-- This has no effect if the node is already a member of the
-- cluster.
joinCluster ::
  (MonadSTM m) =>
  AdminSession node m ->
  -- | Leader of the cluster to join
  node ->
  m (AdminRequest node)
joinCluster session = newCommand session . JoinCluster

-- | Command that a node leave the Raft cluster.
--
-- Note that this node will not shut down unless the 'shutDown'
-- command is also sent to it.
leaveCluster :: (MonadSTM m) => AdminSession node m -> m (AdminRequest node)
leaveCluster session = newCommand session LeaveCluster

-- | Ask a node for the cluster configuration it has committed.
--
-- This is the only way for an admin to tell whether a 'joinCluster' or
-- 'leaveCluster' has actually taken effect.
getClusterConfiguration :: (MonadSTM m) => AdminSession node m -> m (AdminRequest node)
getClusterConfiguration session = newCommand session GetClusterConfiguration

-- | Request that a node shuts down.
shutDown :: (MonadSTM m) => AdminSession node m -> m (AdminRequest node)
shutDown session = newCommand session ShutDown

sendAdminCommand ::
  (MonadTimer m, MonadMask m) =>
  AdminSession node m ->
  Microseconds ->
  node ->
  AdminRequest node ->
  m
    ( Either
        (AdminError node)
        (AdminCommandResult node)
    )
sendAdminCommand session timeout contact req@(MkRequest reqId@(MkAdminRequestId _ seqNum) _ (MkAdminPayload command _)) = do
  expired <- registerDelay (fromIntegral timeout)

  bracket
    register
    deregister
    ( \resultVar -> do
        session.implementation.sendAdminRequest contact req
        atomically $
          (Just <$> readTMVar resultVar <* acknowledge)
            `orElse` (Nothing <$ (readTVar expired >>= check))
    )
    <&> expectedResponse command
  where
    register = atomically $ do
      resultVar <- newEmptyTMVar
      modifyTVar' (mailbox session) (Map.insert reqId resultVar)
      pure resultVar

    deregister _ = atomically $ modifyTVar' session.mailbox (Map.delete reqId)

    acknowledge = modifyTVar' session.outstanding (Set.delete seqNum)

-- TODO: is there a better way to associate valid responses based on the request?
expectedResponse :: AdminCommand node -> Maybe (AdminCommandResult node) -> Either (AdminError node) (AdminCommandResult node)
expectedResponse _ Nothing = Left Timeout
expectedResponse _ (Just (NotLeader leader)) = Left (AdminNotLeader leader)
expectedResponse (JoinCluster {}) (Just JoinInitiated) = Right JoinInitiated
expectedResponse (LeaveCluster {}) (Just LeaveInitiated) = Right LeaveInitiated
expectedResponse GetClusterConfiguration (Just resp@(ClusterConfigurationIs {})) = Right resp
expectedResponse ShutDown (Just ShutdownInitiated) = Right ShutdownInitiated
expectedResponse _ _ = Left UnexpectedAdminResponse
