{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ImportQualifiedPost #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- Interact with a Raft cluster as a client, over gRPC.
--
-- This is "Distributed.Consensus.Raft.Client" specialized to the networking of
-- "Network.GRPC.Raft"; see that module for how sessions and requests work.
--
-- Open a session with 'withSession', then submit entries with 'withRequest' and 'sendRequest':
--
-- > Client.withSession "cert.pem" seedlist $ \session ->
-- >   Client.withRequest session entry $ \request ->
-- >     Client.sendRequest request 5_000_000
--
-- This module is intended to be imported qualified; its exports clash with "Network.GRPC.Raft.Admin".
module Network.GRPC.Raft.Client
  ( -- * Interface
    withSession,
    ClientSession,
    Node (..),

    -- ** Session information
    Generic.sessionId,
    Generic.lowestUnacknowledgedSequenceNum,
    Generic.setLeader,

    -- ** Requests
    withRequest,
    ClientPendingRequest,
    sendRequest,
    SessionError (..),

    -- ** Monitors
    awaitMonitor,
    withMonitor,

    -- * Other exports
    Microseconds,
  )
where

import Control.Concurrent.STM (atomically, newTBQueueIO)
import Control.Concurrent.STM.TQueue (newTQueueIO, readTQueue, writeTQueue)
import Data.Foldable (traverse_)
import Data.List.NonEmpty (NonEmpty)
import Data.List.NonEmpty qualified as NonEmpty
import Distributed.Consensus.Raft (ClientRequest, ClientResponse)
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    ClientPendingRequest,
    ClientSession,
    Microseconds,
    SessionError,
    sendRequest,
    withRequest,
  )
import Distributed.Consensus.Raft.Client qualified as Generic
import Network.GRPC.Raft.Common (Node (..), Protobuf, anonymousNode, deliverTo, enqueue, sendLoop, withPeers)

-- | Open a session with a cluster.
withSession ::
  ( Protobuf (ClientRequest entry monitor Node),
    Protobuf (NonEmpty (ClientResponse Node result))
  ) =>
  -- | Certificates which the certificates of the cluster must chain to.
  FilePath ->
  -- | Initial server seed list
  NonEmpty Node ->
  (ClientSession entry monitor Node result IO -> IO a) ->
  IO a
withSession trusted peers f = do
  responses <- newTQueueIO
  self <- anonymousNode <$> Generic.randomNonce
  withPeers
    trusted
    (newTBQueueIO 1024)
    (\requests conn -> sendLoop @"client-request" conn False requests (Just (deliverTo (traverse_ (writeTQueue responses) . NonEmpty.toList))))
    $ \requestsTo ->
      let impl =
            ClientImplementation
              { sendClientRequest = \to request -> requestsTo to >>= \requests -> enqueue requests request,
                receiveClientResponse = atomically $ readTQueue responses,
                generateClientNonce = Generic.randomNonce,
                -- TODO: configuration
                clientRetryPolicy = Generic.defaultRetryPolicy,
                clientHeartbeatInterval = Generic.defaultHeartbeatInterval
              }
       in Generic.withSession
            self
            peers
            impl
            f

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
  ClientSession entry monitor Node result IO ->
  monitor ->
  IO (Either SessionError result)
awaitMonitor = Generic.awaitMonitor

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
  ClientSession entry monitor Node result IO ->
  monitor ->
  -- | The continuation is given a function to read results from the stream.
  -- This function blocks until results are available.
  (IO (NonEmpty result) -> IO a) ->
  IO (Either SessionError a)
withMonitor = Generic.withMonitor
