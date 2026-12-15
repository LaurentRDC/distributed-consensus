{-# LANGUAGE ImportQualifiedPost #-}

module Control.Distributed.Process.Raft.Client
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

    -- * Other exports
    Microseconds,
  )
where

import Control.Concurrent.Class.MonadSTM (STM)
import Control.Concurrent.STM (atomically, newTQueueIO, readTQueue, writeTQueue)
import Control.Distributed.Process
  ( NodeId,
    Process,
    exit,
    getSelfNode,
    link,
    match,
    matchUnknown,
    nsendRemote,
    receiveWait,
    register,
    spawnLocal,
  )
import Control.Distributed.Process.Raft.Instances ()
import Control.Distributed.Process.Serializable (Serializable)
import Control.Monad (forever)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (traverse_)
import Data.List.NonEmpty (NonEmpty)
import Data.List.NonEmpty qualified as NonEmpty
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    ClientPendingRequest,
    ClientSession,
    Microseconds,
    SequenceNum,
    SessionError (..),
    SessionId,
    withRequest,
  )
import Distributed.Consensus.Raft.Client qualified as Raft.Client

-- | Open a client session, and run an action with a handle to this session.
--
-- It is perfectly safe, and encouraged, to send separate requests in
-- separate threads. However, you should call 'withSession' only once.
--
-- See 'withRequest' to build a request, and 'sendRequest' to send it.
withSession ::
  (Serializable entry, Serializable result) =>
  -- | Nodes of the cluster to contact
  NonEmpty NodeId ->
  (ClientSession entry NodeId result Process -> Process b) ->
  Process b
withSession clusterMembers f = do
  recvQueue <- liftIO newTQueueIO

  mailPid <-
    spawnLocal
      $ forever
      $ receiveWait
        [ -- Responses arrive in batches
          match $ \responses ->
            liftIO
              $ atomically
              $ traverse_
                (writeTQueue recvQueue)
                (NonEmpty.toList responses),
          matchUnknown $ pure ()
        ]

  link mailPid

  register clientMailboxProcessName mailPid

  thisNodeId <- getSelfNode

  Raft.Client.withSession thisNodeId clusterMembers (impl recvQueue) f <* exit mailPid "Completed"
  where
    impl recvQueue =
      ClientImplementation
        { sendClientRequest = (`nsendRemote` serverMailboxProcessName),
          receiveClientResponse = liftIO $ atomically $ readTQueue recvQueue,
          generateClientNonce = Raft.Client.randomNonce,
          clientRetryPolicy = Raft.Client.defaultRetryPolicy
        }

clientMailboxProcessName :: String
clientMailboxProcessName = "raft-consensus-client-inbox"

serverMailboxProcessName :: String
serverMailboxProcessName = "raft-consensus-server-inbox"

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
sessionId :: ClientSession entry NodeId result Process -> SessionId
sessionId = Raft.Client.sessionId

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: ClientSession entry NodeId result Process -> STM Process SequenceNum
lowestUnacknowledgedSequenceNum = Raft.Client.lowestUnacknowledgedSequenceNum

-- | Force-set a leader to this session.
--
-- This only tells the session where to send its next request. The session
-- already follows redirects and searches the cluster when no leader is known,
-- so this is rarely needed: it is useful if you know something the cluster
-- does not, for example from outside the cluster.
setLeader :: ClientSession entry NodeId result Process -> NodeId -> Process ()
setLeader = Raft.Client.setLeader

-- | Send a client request to a Raft cluster, and wait for its result.
--
-- The request is sent to the leader the session currently knows about, and follows
-- redirects if the leader has changed. Retrying may continue -- until the timeout expires,
-- according to the retry policy of 'ClientImplementation'.
--
-- If the request times out, retrying should be performed by the client, re-using
-- the same 'ClientPendingRequest'.
--
-- It is perfectly safe, and encouraged, to send separate requests in
-- separate threads.
sendRequest ::
  ClientPendingRequest s entry NodeId result Process ->
  Microseconds ->
  Process
    (Either SessionError result)
sendRequest = Raft.Client.sendRequest
