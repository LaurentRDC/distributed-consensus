{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}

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
-- by calling 'withSession', and all requests originate from the
-- resulting 'ClientSession' handle.
--
-- This module is intended to be imported qualified; its exports
-- clash with the exports of "Distributed.Consensus.Raft.Admin".
--
-- Try to keep sessions open as long as possible -- ideally for the length
-- of a client's lifetime.
--
-- Clients create requests using 'withRequest', and send those requests
-- to a cluster via 'sendRequest'.
--
-- To be notified when the state of the cluster reaches a condition of interest,
-- use 'awaitMonitor'.
--
-- === Example
--
-- The example below runs against a mock cluster, which is a single node, @"n1"@,
-- whose state machine is a running total. Entries are numbers to add to the total,
-- and the result of an entry is the new total.
--
-- To talk to a cluster, a client needs a 'ClientImplementation', which describes how
-- to send requests to the cluster, and how to receive its responses. In a real
-- application, this is where you plug in your networking layer; for this example,
-- @send@ and @recv@ are mocked:
--
-- >>> import Data.List.NonEmpty (NonEmpty (..))
-- >>> import qualified Distributed.Consensus.Raft.Client as Client
-- >>> import Distributed.Consensus.Raft.Client (ClientImplementation (..))
-- >>> :{
-- let impl = ClientImplementation
--       { sendClientRequest = send,
--         receiveClientResponse = recv,
--         generateClientNonce = Client.randomNonce,
--         clientRetryPolicy = Client.defaultRetryPolicy,
--         clientHeartbeatInterval = Client.defaultHeartbeatInterval
--       }
-- :}
--
-- All client interactions are done through a session. The simplest way to interact with a
-- cluster is therefore to do the following:
--
-- >>> :{
-- Client.withSession "n1" ("n1" :| []) impl $ \session ->
--   Client.withRequest session 5 $ \req ->
--     Client.sendRequest req 1000000
-- :}
-- Right 5
--
-- In practice, a session should be kept open as long as possible. This is because sessions
-- carry state in the cluster and the client, both for performance and safety. In particular,
-- it is _perfectly_ safe to retry requests in the same session, even if the request mutates
-- the cluster's state machine; any request is applied at most _once_ per session.
--
-- Here's an example of sending two requests in the same session:
--
-- >>> :{
-- Client.withSession "n1" ("n1" :| []) impl $ \session -> do
--   let add n = Client.withRequest session n $ \req -> Client.sendRequest req 1000000
--   (,) <$> add 1 <*> add 1
-- :}
-- (Right 6,Right 7)
module Distributed.Consensus.Raft.Client
  ( -- * Interface
    withSession,
    ClientSession,

    -- ** Session information
    sessionId,
    lowestUnacknowledgedSequenceNum,
    setLeader,

    -- ** Requests
    withRequest,
    ClientPendingRequest,
    sendRequest,
    SessionError (..),

    -- ** Monitors
    awaitMonitor,
    withMonitor,

    -- ** Configuration
    ClientImplementation (..),
    randomNonce,

    -- *** Retrying
    RetryPolicyM,
    defaultRetryPolicy,
    defaultHeartbeatInterval,

    -- ** Messaging
    ClientRequest,
    ClientOperation (..),
    Request (..),
    RequestPayload (..),
    ClientResponse,
    Response (..),
    ResponsePayload (..),

    -- * Other exports
    SessionId (..),
    Nonce (..),
    SequenceNum,
    Microseconds,
    ClientRequestId (..),
  )
where

import Control.Concurrent.Class.MonadSTM
  ( MonadSTM,
    STM,
    atomically,
    newEmptyTMVarIO,
    retry,
    takeTMVar,
    tryPutTMVar,
  )
import Control.Monad (void)
import Control.Monad.Class.MonadAsync (MonadAsync (race))
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadThrow (MonadMask, bracket, throwIO)
import Control.Monad.Class.MonadTimer (MonadTimer)
import Data.Foldable (traverse_)
import Data.List.NonEmpty (NonEmpty)
import Distributed.Consensus.Raft.Domain (Nonce (..))
import Distributed.Consensus.Raft.Domain.Client
  ( ClientOperation (..),
    ClientRequest,
    ClientRequestId (..),
    ClientResponse,
    SequenceNum,
    SessionId (..),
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
    StreamError (..),
    defaultHeartbeatInterval,
    defaultRetryPolicy,
    randomNonce,
  )
import qualified Distributed.Consensus.Raft.Session as Session
import Distributed.Consensus.Raft.Timer (Microseconds)

-- $setup
-- Mock cluster for the examples in the module header. This chunk is not part of
-- the rendered documentation; doctest runs it before the examples.
--
-- >>> import Control.Concurrent.Chan (Chan, newChan, readChan, writeChan)
-- >>> import Data.IORef (atomicModifyIORef', newIORef)
-- >>> import qualified Data.Set as Set
-- >>> import Data.Void (Void, absurd)
-- >>> import Distributed.Consensus.Raft (ClusterConfiguration (..), ClusterView (..))
-- >>> import qualified Distributed.Consensus.Raft.Client as Client
-- >>> import Distributed.Consensus.Raft.Client (ClientOperation (..), Request (..), RequestPayload (..), Response (..), ResponsePayload (..), SessionId (..))
--
-- >>> inbox <- newChan :: IO (Chan (Client.ClientResponse String Int))
-- >>> total <- newIORef (0 :: Int)
-- >>> let view = ClusterView 0 (Simple (Set.fromList ["n1"]))
-- >>> :{
-- let reply req = case requestPayload req of
--       RegisterSession _ -> pure (SessionRegistered (SessionId 0 1) view)
--       Heartbeat -> pure (HeartbeatEcho view mempty)
--       RequestPayload (Apply n) -> ResponsePayload <$> atomicModifyIORef' total (\t -> (t + n, t + n))
--       -- This example doesn't use monitors
--       RequestPayload (Notify v _) -> absurd v
--       RequestPayload (Watch v _) -> absurd v
--     send node req = reply req >>= writeChan inbox . Response (requestId req) (Just node)
--     recv = readChan inbox
-- :}

-- | Implementation of communication between a client and a cluster.
--
-- Besides the requests you create with 'withRequest', a session sends requests
-- with a 'Heartbeat' payload to the leader periodically
--
-- See the @raft-consensus-distributed-process@ package for an example
-- implementation for the Cloud Haskell ecosystem.
--
-- === Surfacing unreachable nodes
--
-- The networking layer is responsible for noticing that a node has crashed, or
-- can't be reached. 'awaitMonitor' will automatically follow leadership changes,
-- so without this, a monitor may wait forever due to a leader crash.
--
-- To surface such a failure, for every request sent to the failed node which
-- hasn't been answered, 'receiveClientResponse' should return:
--
-- @
-- 'Response' requestId 'Nothing' ('NotLeader' clusterView)
-- @
--
-- The session then tries another node of the cluster, which redirects it to the
-- leader. @clusterView@ should be the most recent one received in a response.
data ClientImplementation entry monitor node result m = ClientImplementation
  { -- | Send a request to a node.
    sendClientRequest :: node -> ClientRequest entry monitor node -> m (),
    -- | Receive the next response, from any node. This should block until
    -- a response is available.
    receiveClientResponse :: m (ClientResponse node result),
    -- | Generate a globally-unique nonce.
    --
    -- See 'randomNonce' for a good default implementation if
    -- the underlying monad @m@ supports IO.
    generateClientNonce :: m Nonce,
    -- | Retrying policy for client requests. This retrying mechanism
    -- only apply within the timeout window of 'sendRequest'.
    --
    -- See 'defaultRetryPolicy' for a default implementation.
    --
    -- @since 0.3.0.0
    clientRetryPolicy :: RetryPolicyM m,
    -- | How often the session sends a heartbeat. This should be at least
    -- every 30 seconds, but it could be more often.
    --
    -- The reason to decrease the interval is that, under high throughput,
    -- a dead leader needs to be surfaced faster to ensure that monitors
    -- see all state changes, which might require a history replay.
    --
    -- Use 'defaultHeartbeatInterval' unless you know why you're changing it!
    --
    -- @since 0.4.0.0
    clientHeartbeatInterval :: Microseconds
  }

clientToSessionImplementation ::
  ClientImplementation entry monitor node result m ->
  SessionImplementation
    ClientRequestId
    node
    (ClientOperation entry monitor)
    result
    m
clientToSessionImplementation clientImpl =
  SessionImplementation
    { implSendRequest = clientImpl.sendClientRequest,
      implReceiveResponse = clientImpl.receiveClientResponse,
      implGenerateNonce = clientImpl.generateClientNonce,
      implMakeRequestId = ClientRequestId,
      implMakeRegistrationId = ClientRegistrationId,
      implRetryPolicy = clientImpl.clientRetryPolicy,
      implHeartbeatInterval = clientImpl.clientHeartbeatInterval
    }

-- | Open a client session, and run an action with with a handle
-- to this session (of type 'ClientSession').
--
-- The typical way you would use 'withSession' is like so:
--
-- @
-- 'withSession' self seeds impl $ \\session ->
--     'withRequest' session entry $ \\req -> do
--         let go = do
--                 result <- 'sendRequest' req 1_000_000
--                 case result of
--                     Left 'Timeout' -> go -- retry
--                     Left 'NoKnownLeader' -> go -- retry
--                     Left ('ExpiredSession' _) -> exitFailure
--                     Right r -> pure r
--
--         go
-- @
--
-- It is perfectly fine to either share the 'ClientSession' across threads,
-- or send requests from their own threads.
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
  -- | Client implementation details
  ClientImplementation entry monitor node result m ->
  (ClientSession entry monitor node result m -> m a) ->
  m a
withSession self seeds impl f =
  Session.withSession self seeds (clientToSessionImplementation impl) (f . ClientSession)

-- | Handle to an open client session. See 'withSession'.
newtype ClientSession entry monitor node result m
  = ClientSession (Session ClientRequestId node (ClientOperation entry monitor) result m)

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
sessionId :: ClientSession entry monitor node result m -> SessionId
sessionId (ClientSession session) = Session.sessionId session

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: (MonadSTM m) => ClientSession entry monitor node result m -> STM m SequenceNum
lowestUnacknowledgedSequenceNum (ClientSession session) = Session.lowestUnacknowledgedSequenceNum session

-- | Force-set a leader to this session.
--
-- This only tells the session where to send its next request. The session
-- already follows redirects and searches the cluster when no leader is known,
-- so this is rarely needed: it is useful if you know something the cluster
-- does not, for example from outside the cluster.
setLeader :: (MonadSTM m) => ClientSession entry monitor node result m -> node -> m ()
setLeader (ClientSession session) = Session.setLeader session

-- | A client request prior to a response.
newtype ClientPendingRequest s entry monitor node result m
  = ClientPendingRequest
      ( Session.PendingRequest
          s
          ClientRequestId
          node
          (ClientOperation entry monitor)
          result
          m
      )

-- | Create a request to apply an entry to the replicated state machine, and run
-- an action which may send it, possibly several times. The only useful thing you
-- can do with a 'ClientPendingRequest' is to call 'sendRequest', but you have control
-- over retrying.
--
-- @since 0.3.0.0
withRequest ::
  (MonadSTM m, MonadMask m) =>
  ClientSession entry monitor node result m ->
  entry ->
  (forall s. ClientPendingRequest s entry monitor node result m -> m a) ->
  m a
withRequest (ClientSession session) entry f =
  Session.withRequest session (RequestPayload (Apply entry)) (f . ClientPendingRequest)

-- | Send a client request to a Raft cluster once, and wait for its result.
--
-- The request is sent to the leader the session currently knows about, and follows
-- redirects if the leader has changed. Retrying may continue -- until the timeout expires,
-- according to the retry policy of 'ClientImplementation'.
--
-- If the request times out, you may call 'sendRequest' again with the same request.
--
-- It is perfectly safe, and encouraged, to send separate requests in
-- separate threads. However, you should call 'withSession' only once.
--
-- The timeout covers the whole call, redirections included. Because
-- 'Microseconds' is a 32-bit integer, timeouts are limited to about 35 minutes.
sendRequest ::
  (MonadTimer m, MonadMask m, Ord node) =>
  ClientPendingRequest s entry monitor node result m ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  m
    ( Either
        SessionError
        result
    )
sendRequest (ClientPendingRequest pending) timeout =
  Session.sendRequest
    pending
    timeout
    Nothing -- clients always send requests to the leader

-- | Wait until the state of the cluster satisfies a monitor, and return
-- the monitor's result.
--
-- Once the leader has acknowledged the monitor, it is *guaranteed* to be run on
-- every subsequent state transition, even across leader changes. If this can't
-- be honoured, then @'Left' 'SessionError'@ is returned.
--
-- If you want to get an infinite stream of state changes that satisfies the monitor,
-- see 'withMonitor'.
--
-- @since 0.4.0.0
awaitMonitor ::
  (MonadTimer m, MonadMask m, Ord node) =>
  ClientSession entry monitor node result m ->
  monitor ->
  m (Either SessionError result)
awaitMonitor (ClientSession session) monitor =
  Session.awaitResult session (Notify monitor)

-- | Register a streaming monitor with the cluster and consume its output.
--
-- The stream guarantees that it will either see all state transitions, only once,
-- and in order, OR 'withMonitor' will return a 'SessionError'.
--
-- If you only care about being notified on the _first_ successful run of @monitor@,
-- see 'awaitMonitor'.
--
-- @since 0.4.0.0
withMonitor ::
  (MonadAsync m, MonadMask m) =>
  ClientSession entry monitor node result m ->
  monitor ->
  -- | The continuation is given a function to read results from the stream.
  -- This function blocks until results are available.
  (m (NonEmpty result) -> m a) ->
  m (Either SessionError a)
withMonitor (ClientSession session) monitor f =
  bracket
    (Session.stream session (Watch monitor))
    (traverse_ Session.streamDeregister)
    ( either
        (pure . Left)
        ( \streamHandle -> do
            failure <- newEmptyTMVarIO
            let pull =
                  Session.nextResults streamHandle >>= \case
                    Right results -> pure results
                    Left (StreamSessionError err) -> do
                      atomically $ void $ tryPutTMVar failure err
                      atomically retry -- block forever since this stream is now unusable
                    Left StreamIsStopped ->
                      -- This cannot happen, as we manage the stream internally
                      throwIO $ userError "Unexpected stream error: stream is stopped"
            race (atomically $ takeTMVar failure) (f pull)
        )
    )
