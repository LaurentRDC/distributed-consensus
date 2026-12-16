{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ImportQualifiedPost #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- Administer a Raft cluster over gRPC.
--
-- This is "Distributed.Consensus.Raft.Admin" specialized to the networking of
-- "Network.GRPC.Raft"; see that module for how sessions and requests work.
-- Open a session with 'withSession', then submit commands with 'withRequest' and 'sendRequest':
--
-- > Admin.withSession "cert.pem" seedlist $ \session ->
-- >   Admin.withRequest session GetClusterConfiguration $ \request ->
-- >     Admin.sendRequest request 5_000_000 Nothing
--
-- This module is intended to be imported qualified; its exports clash with "Network.GRPC.Raft.Client".
module Network.GRPC.Raft.Admin
  ( -- * Interface
    withSession,
    AdminSession,
    Node (..),

    -- ** Session information
    Generic.sessionId,
    Generic.lowestUnacknowledgedSequenceNum,
    Generic.setLeader,

    -- ** Requests
    withRequest,
    AdminPendingRequest,
    sendRequest,
    SessionError (..),

    -- * Other exports
    Microseconds,
  )
where

import Control.Concurrent.STM (atomically, newTBQueueIO)
import Control.Concurrent.STM.TQueue (newTQueueIO, readTQueue, writeTQueue)
import Data.List.NonEmpty (NonEmpty)
import Distributed.Consensus.Raft (AdminRequest, AdminResponse)
import Distributed.Consensus.Raft.Admin
  ( AdminImplementation (..),
    AdminPendingRequest,
    AdminSession,
    Microseconds,
    SessionError,
    sendRequest,
    withRequest,
  )
import Distributed.Consensus.Raft.Admin qualified as Generic
import Network.GRPC.Raft.Common (Node (..), Protobuf, anonymousNode, deliverTo, enqueue, sendLoop, withPeers)

-- | Open an administrative session with a cluster.
withSession ::
  (Protobuf (AdminRequest Node), Protobuf (AdminResponse Node)) =>
  -- | Certificates which the certificates of the cluster must chain to.
  FilePath ->
  -- | Initial server seed list
  NonEmpty Node ->
  (AdminSession Node IO -> IO a) ->
  IO a
withSession trusted peers f = do
  responses <- newTQueueIO
  self <- anonymousNode <$> Generic.randomNonce
  withPeers
    trusted
    (newTBQueueIO 1024)
    (\requests conn -> sendLoop @"admin-request" conn False requests (Just (deliverTo (writeTQueue responses))))
    $ \requestsTo ->
      let impl =
            AdminImplementation
              { sendAdminRequest = \to request -> requestsTo to >>= \requests -> enqueue requests request,
                receiveAdminResponse = atomically $ readTQueue responses,
                generateAdminNonce = Generic.randomNonce,
                -- TODO: configuration
                adminRetryPolicy = Generic.defaultRetryPolicy
              }
       in Generic.withSession
            self
            peers
            impl
            f
