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
-- Interface to interact with a Raft cluster as a client.
--
-- === How to use this module
--
-- The key piece of information to use this module effectively is that
-- interactions are done in /sessions/. A client starts a session
-- by calling 'withClientSession', and all requests will have to originate
-- by using the handle to a 'ClientSession'.
--
-- Try to keep sessions open as long as possible -- ideally for the length
-- of a client's lifetime.
--
-- Clients create requests using 'newRequest', and send those requests
-- to a cluster via 'sendClientRequest'. Interacting with a cluster may
-- require retrying or redirecting requests; reuse requests as much as possible.
-- To keep the implementation flexible, retrying and redirecting is something
-- you need to do yourself.
module Distributed.Consensus.Raft.Client
  ( -- * Interface
    withClientSession,
    ClientSession,

    -- ** Session information
    clientSessionId,
    lowestUnacknowledgedSequenceNum,

    -- ** Creating requests
    newRequest,

    -- ** Sending requests
    sendClientRequest,
    ClientError (..),

    -- ** Configuration
    ClientImplementation (..),

    -- * Other exports
    SessionId,
    sessionId,
    SequenceNum,
    Microseconds,
    ClientRequestId (..),
    ClientRequest,
    ClientPayload (..),
    Request (..),
    ClientResponse,
    Response (..),
    ClientResult (..),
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
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft.Domain.Client
  ( ClientPayload (..),
    ClientRequest,
    ClientRequestId (..),
    ClientResponse,
    ClientResult (..),
    SequenceNum,
    SessionId,
    sessionId,
  )
import Distributed.Consensus.Raft.Messaging (Request (..), Response (..))
import Distributed.Consensus.Raft.Timer (Microseconds)
import Lens.Micro.Platform (makeLenses)

-- | Implementation of communication between a client and a cluster.
--
-- See the @raft-consensus-distributed-process@ package for an example
-- implementation for the Cloud Haskell ecosystem.
data ClientImplementation entry node result m = ClientImplementation
  { sendRequest :: node -> ClientRequest entry node -> m (),
    receiveResponse :: m (ClientResponse node result),
    -- | Generate a globally-unique session ID.
    generateSessionId :: node -> m SessionId
  }

-- | Open a client session, and run an action with with a handle
-- to this session (of type 'ClientSession').
--
-- The typical way you would use 'withClientSession' is like so:
--
-- @
-- 'withClientSession' nodeId $ \\session-> do
--     req <- 'newRequest' session someRequest
--
--     let go serverNode =
--             'sendClientRequest' session 1000000 serverNode req >>= \case
--                Left ('Redirect' otherServerNode) -> go otherServerNode
--                Left _ -> go serverNode -- infinite retries
--                Right resp -> pure resp
--
--     go lastKnownLeader
-- @
--
-- It is perfectly fine to either share the 'ClientSession' across threads,
-- or launch requests in their own thread using 'async'.
withClientSession ::
  ( MonadAsync m,
    MonadFork m,
    MonadMask m
  ) =>
  -- | self identification
  node ->
  -- | Client implementation details
  ClientImplementation entry node result m ->
  (ClientSession entry node result m -> m a) ->
  m a
withClientSession self impl withSession = do
  session <-
    MkClientSession self
      <$> generateSessionId impl self
      <*> newTVarIO 0
      <*> newTVarIO mempty
      <*> pure impl
      <*> newTVarIO mempty

  let recvLoop = forever $ do
        receiveResponse impl >>= \resp -> do
          atomically $ do
            readTVar (mailbox session)
              -- Using 'tryPutTMVar' here in case a response is duplicated
              >>= traverse_ (void . (`tryPutTMVar` resp))
                . Map.lookup (responseRequestId resp)

  withAsync
    recvLoop
    $ \thread -> do
      link thread
      withSession session

data ClientSession entry node result m
  = MkClientSession
  { node :: !node,
    currentSessionId :: !SessionId,
    nextSequenceNum :: !(TVar m SequenceNum),
    outstanding :: !(TVar m (Set SequenceNum)),
    implementation :: ClientImplementation entry node result m,
    mailbox :: TVar m (Map ClientRequestId (TMVar m (ClientResponse node result)))
  }

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
clientSessionId :: ClientSession entry node result m -> SessionId
clientSessionId = currentSessionId

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: (MonadSTM m) => ClientSession entry node result m -> STM m SequenceNum
lowestUnacknowledgedSequenceNum session =
  readTVar (outstanding session)
    <&> Set.lookupMin
    >>= maybe (readTVar (nextSequenceNum session)) pure

makeLenses ''ClientImplementation

-- | Possible client errors
data ClientError entry node
  = -- | The client should make the request to another node
    Redirect node
  | Timeout
  | NoKnownLeader
  deriving (Eq, Show, Ord)

newRequest :: (MonadSTM m) => ClientSession entry node result m -> entry -> m (ClientRequest entry node)
newRequest session entry = do
  (seqNum, oldestOutstanding) <- atomically $ do
    nextSeqNum <- stateTVar (nextSequenceNum session) (\n -> (n, succ n))
    modifyTVar' (outstanding session) (Set.insert nextSeqNum)
    (nextSeqNum,) <$> lowestUnacknowledgedSequenceNum session

  pure $
    MkRequest
      { requestId = MkClientRequestId (currentSessionId session) seqNum,
        requestOriginator = node session,
        requestPayload =
          MkClientPayload
            { cpEntry = entry,
              cpOldestOutstandingSequenceNum =
                oldestOutstanding
            }
      }

-- | Send a request to a Raft cluster.
--
-- The user must take care to handle the possible 'ClientError's, and be
-- ready to retry.
--
-- First, it is quite likely that the server will redirect requests
-- via @'Redirect' otherServer@. 'request' does not follow that redirect,
-- as you may want to control delays and retries.
--
-- Second, there is an unlikely, but real, possibility that the server
-- replies with 'NoKnownLeader'. In this case, you should try two things:
--
-- * Retry the request, which may resolve itself
-- * If retrying doesn't work, you should try to send the request to another server.
--   It may be beneficial to keep a memory of all servers ever contacted for this
--   particular purpose.
--
-- It is perfectly safe, and encouraged, to send separate requests in
-- separate threads. However, you should call 'withClientSession' only once.
sendClientRequest ::
  (MonadTimer m, MonadMask m) =>
  ClientSession entry node result m ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  node ->
  ClientRequest entry node ->
  m
    ( Either
        (ClientError entry node)
        (node, result)
    )
sendClientRequest session timeout lastKnownLeader req@(MkRequest reqId@(MkClientRequestId _ seqNum) _ _) = do
  expired <- registerDelay (fromIntegral timeout)

  bracket
    register
    deregister
    ( \resultVar -> do
        session.implementation.sendRequest lastKnownLeader req
        atomically $
          (Just <$> readTMVar resultVar <* acknowledge)
            `orElse` (Nothing <$ (readTVar expired >>= check))
    )
    >>= \case
      Nothing -> pure $ Left Timeout
      Just (MkResponse _ (Just actualLeaderId) NotLeader) -> pure $ Left $ Redirect actualLeaderId
      Just (MkResponse _ (Just leader) (Success result)) -> pure $ Right (leader, result)
      -- TODO: what if leader is @Nothing@ but response is `Success`??
      Just (MkResponse _ Nothing _) -> pure $ Left NoKnownLeader
  where
    register = atomically $ do
      resultVar <- newEmptyTMVar
      modifyTVar' (mailbox session) (Map.insert reqId resultVar)
      pure resultVar

    deregister _ = atomically $ modifyTVar' session.mailbox (Map.delete reqId)

    acknowledge = modifyTVar' session.outstanding (Set.delete seqNum)
