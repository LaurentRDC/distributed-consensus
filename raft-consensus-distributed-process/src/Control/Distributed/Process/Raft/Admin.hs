{-# LANGUAGE ImportQualifiedPost #-}

module Control.Distributed.Process.Raft.Admin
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

    -- * Other exports
    Microseconds,
    Raft.Admin.AdminCommand (..),
    AdminCommandResult (..),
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
import Control.Monad (forever)
import Control.Monad.IO.Class (liftIO)
import Data.List.NonEmpty (NonEmpty)
import Distributed.Consensus.Raft.Admin
  ( AdminCommandResult,
    AdminImplementation (..),
    AdminPendingRequest,
    AdminSession,
    Microseconds,
    SequenceNum,
    SessionError (..),
    SessionId,
    withRequest,
  )
import Distributed.Consensus.Raft.Admin qualified as Raft.Admin

-- | Open an admin session, and run an action with a handle to this session.
--
-- It is perfectly safe, and encouraged, to send separate requests in
-- separate threads. However, you should call 'withSession' only once.
withSession ::
  -- | Nodes of the cluster to contact
  NonEmpty NodeId ->
  (AdminSession NodeId Process -> Process b) ->
  Process b
withSession clusterMembers f = do
  recvQueue <- liftIO newTQueueIO

  mailPid <-
    spawnLocal $
      forever $
        receiveWait
          [ match $ liftIO . atomically . writeTQueue recvQueue,
            matchUnknown $ pure ()
          ]

  link mailPid

  register adminMailboxProcessName mailPid

  thisNodeId <- getSelfNode

  Raft.Admin.withSession thisNodeId clusterMembers (impl recvQueue) f <* exit mailPid "Completed"
  where
    impl recvQueue =
      AdminImplementation
        { sendAdminRequest = (`nsendRemote` adminMailboxProcessName),
          receiveAdminResponse = liftIO $ atomically $ readTQueue recvQueue,
          generateAdminNonce = Raft.Admin.randomNonce,
          adminRetryPolicy = Raft.Admin.defaultRetryPolicy
        }

-- | This value needs to be kept in sync with 'Control.Distributed.Process.Raft'.
-- The alternative would be a tiny shared library...
adminMailboxProcessName :: String
adminMailboxProcessName = "raft-consensus-admin-mailbox"

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
sessionId :: AdminSession NodeId Process -> SessionId
sessionId = Raft.Admin.sessionId

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: AdminSession NodeId Process -> STM Process SequenceNum
lowestUnacknowledgedSequenceNum = Raft.Admin.lowestUnacknowledgedSequenceNum

-- | Force-set a leader to this session.
--
-- This only tells the session where to send its next request. The session
-- already follows redirects and searches the cluster when no leader is known,
-- so this is rarely needed: it is useful if you know something the cluster
-- does not, for example from outside the cluster.
setLeader :: AdminSession NodeId Process -> NodeId -> Process ()
setLeader = Raft.Admin.setLeader

-- | Send an admin request to a Raft cluster, and wait for its result.
--
-- See 'Raft.Admin.sendRequest' for details.
sendRequest ::
  AdminPendingRequest s NodeId Process ->
  -- | Maximum time to wait for a response.
  Microseconds ->
  -- | Node to command. If @Nothing@, the command is sent to
  -- the leader of the cluster
  Maybe NodeId ->
  Process
    ( Either
        SessionError
        (AdminCommandResult NodeId)
    )
sendRequest = Raft.Admin.sendRequest
