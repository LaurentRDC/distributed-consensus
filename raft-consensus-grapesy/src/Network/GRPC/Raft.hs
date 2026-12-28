{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- 'Networking' for @raft-consensus@ over gRPC, via @grapesy@.
--
-- This module is for the /servers/ of a cluster. To talk to a cluster, see
-- "Network.GRPC.Raft.Client" and "Network.GRPC.Raft.Admin".
--
-- === Usage
--
-- 'withNetworking' starts a gRPC server on a 'Node' and gives you a 'Networking':
--
-- > withNetworking tls self $ \network ->
-- >   withRaftServer config (InCluster peers) initialState
-- >     Implementation {networking = network, ..}
-- >     serve
--
-- === Protobuf schema
--
-- Messages are Protobuf, but this package does not define the schema: you must provide the
-- encoding and decoding via a 'Protobuf' instance for each of the Raft message types, for example
-- @'Protobuf' ('RPC' entry 'Node' result state)@. This is because only you
-- can write the @.proto@ file; Protobuf encodings don't compose the way Haskell typeclasses do.
-- See 'Protobuf' for how to write an instance.
--
-- Client responses are sent in /batches/ in one message, which increases throughput significantly.
-- The instance you provide is therefore for @'NonEmpty' ('ClientResponse' 'Node' result)@. In Protobuf,
-- this looks like:
--
-- > message ClientResponses {
-- >   repeated ClientResponse responses = 1;
-- > }
--
-- === Security
--
-- All communication is over TLS, packaged under 'TLSConfig'. Servers are authenticated by their
-- certificate; clients are not.
module Network.GRPC.Raft
  ( -- * Cluster networking
    withNetworking,

    -- * Common exports
    Node (..),
    TLSConfig (..),
    Protobuf (..),
  )
where

import Control.Concurrent.Async (mapConcurrently_)
import Control.Concurrent.STM
  ( TBQueue,
    atomically,
    flushTQueue,
    newTBQueueIO,
    newTQueueIO,
    newTVarIO,
    readTQueue,
    retry,
    writeTQueue,
  )
import Data.ByteString (StrictByteString)
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Distributed.Consensus.Raft
  ( AdminRequest,
    AdminResponse,
    ClientRequest,
    ClientResponse,
    Networking (..),
    RPC (IS),
    RPCResult,
    Request (requestOriginator),
  )
import Network.GRPC.Raft.Common
  ( Node (..),
    Protobuf (..),
    TLSConfig (..),
    enqueue,
    enqueueSnapshot,
    respond,
    sendLoop,
    serve,
    serveRequests,
    withPeers,
    withServer,
  )

data Lanes = Lanes
  { rpcLane :: !(TBQueue StrictByteString),
    -- There can only be one snapshot, but having this
    -- be a queue of length 1 makes the handling of all lanes uniform
    snapshotLane :: !(TBQueue StrictByteString),
    rpcResultLane :: !(TBQueue StrictByteString)
  }

-- | Run a gRPC server on the given node for the duration of the action.
--
-- Combine with 'Distributed.Consensus.Raft.withRaftServer'.
withNetworking ::
  ( Protobuf (RPC entry Node result state),
    Protobuf (RPCResult Node result),
    Protobuf (ClientRequest entry monitor Node),
    Protobuf (NonEmpty (ClientResponse Node result)),
    Protobuf (AdminRequest Node),
    Protobuf (AdminResponse Node)
  ) =>
  TLSConfig ->
  -- | Self identification. The local gRPC server will be
  -- bound to this host and port.
  Node ->
  (Networking entry monitor Node result state IO -> IO a) ->
  IO a
withNetworking tls self k = do
  rpcs <- newTQueueIO
  rpcResults <- newTQueueIO
  clientRequests <- newTQueueIO
  adminRequests <- newTQueueIO
  clientStreams <- newTVarIO mempty
  adminStreams <- newTVarIO mempty
  let handlers =
        [ serve @"rpc" (writeTQueue rpcs),
          serve @"snapshot" (writeTQueue rpcs),
          serve @"rpc-result" (writeTQueue rpcResults),
          serveRequests @"client-request" clientStreams (pure . encodeProtobuf) requestOriginator (writeTQueue clientRequests),
          serveRequests @"admin-request" adminStreams (map encodeProtobuf . toList) requestOriginator (writeTQueue adminRequests)
        ]
  withServer tls self handlers $ withPeers (tcTrusted tls) newLanes sendLanes $ \peer ->
    k
      Networking
        { sendRPC = \to rpc -> do
            Lanes {rpcLane, snapshotLane} <- peer to
            case rpc of
              IS _ -> enqueueSnapshot snapshotLane rpc
              _ -> enqueue rpcLane rpc,
          sendRPCResult = \to result -> peer to >>= \Lanes {rpcResultLane} -> enqueue rpcResultLane result,
          sendClientResponse = respond clientStreams,
          sendAdminResponse = respond adminStreams,
          receiveRPC = atomically $ readTQueue rpcs,
          receiveRPCResult = atomically $ readTQueue rpcResults,
          receiveAdminRequest = atomically $ readTQueue adminRequests,
          -- Taking everything that is queued allows pipelining client requests
          receiveClientRequests =
            atomically $
              flushTQueue clientRequests >>= \case
                [] -> retry
                (r : rs) -> pure (r :| rs)
        }
  where
    newLanes = Lanes <$> newTBQueueIO 1024 <*> newTBQueueIO 1 <*> newTBQueueIO 1024
    sendLanes Lanes {rpcLane, snapshotLane, rpcResultLane} conn =
      mapConcurrently_
        id
        [ sendLoop @"rpc" conn False rpcLane Nothing,
          sendLoop @"snapshot" conn True snapshotLane Nothing,
          sendLoop @"rpc-result" conn False rpcResultLane Nothing
        ]
