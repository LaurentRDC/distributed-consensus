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

    -- ** Monitors
    awaitMonitor,
    withMonitor,

    -- * Other exports
    Microseconds,
  )
where

import Control.Concurrent.Class.MonadSTM (STM)
import Control.Concurrent.STM (TQueue, atomically, newTQueueIO, readTQueue, writeTQueue)
import Control.Distributed.Process
  ( NodeId,
    NodeMonitorNotification (..),
    Process,
    exit,
    getSelfNode,
    link,
    match,
    matchUnknown,
    monitorNode,
    nsendRemote,
    receiveWait,
    register,
    send,
    spawnLocal,
  )
import Control.Distributed.Process.Raft.Instances ()
import Control.Distributed.Process.Serializable (Serializable)
import Control.Monad (unless, void)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (traverse_)
import Data.Foldable qualified (foldl') -- compat with GHC 9.8 and earlier
import Data.List.NonEmpty (NonEmpty)
import Data.List.NonEmpty qualified as NonEmpty
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Set (Set)
import Data.Set qualified as Set
import Distributed.Consensus.Raft (ClusterConfiguration (..), ClusterView (..))
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    ClientPendingRequest,
    ClientRequest,
    ClientRequestId,
    ClientResponse,
    ClientSession,
    Microseconds,
    Request (..),
    Response (..),
    ResponsePayload (..),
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
--
-- The nodes which requests are sent to are monitored. If one of them crashes or
-- disconnects, the session looks for the leader elsewhere.
withSession ::
  forall entry monitor result b.
  (Serializable entry, Serializable monitor, Serializable result) =>
  -- | Nodes of the cluster to contact
  NonEmpty NodeId ->
  (ClientSession entry monitor NodeId result Process -> Process b) ->
  Process b
withSession clusterMembers f = do
  recvQueue <- liftIO newTQueueIO

  let initialState :: MailboxState entry monitor
      initialState =
        MailboxState
          { msUnanswered = mempty,
            msMonitored = mempty,
            msClusterView = ClusterView 0 (Simple (Set.fromList (NonEmpty.toList clusterMembers)))
          }

  mailPid <- spawnLocal $ mailbox recvQueue initialState

  link mailPid

  register clientMailboxProcessName mailPid

  thisNodeId <- getSelfNode

  Raft.Client.withSession thisNodeId clusterMembers (impl mailPid recvQueue) f <* exit mailPid "Completed"
  where
    impl mailPid recvQueue =
      ClientImplementation
        { sendClientRequest = \node request -> do
            -- The mailbox is told first, so that it knows about the request before
            -- any response. The request itself is sent from here, such that it isn't
            -- lost if the session closes right after.
            send mailPid (node, request)
            nsendRemote node serverMailboxProcessName request,
          receiveClientResponse = liftIO $ atomically $ readTQueue recvQueue,
          generateClientNonce = Raft.Client.randomNonce,
          clientRetryPolicy = Raft.Client.defaultRetryPolicy,
          clientHeartbeatInterval = Raft.Client.defaultHeartbeatInterval
        }

data MailboxState entry monitor = MailboxState
  { -- | Requests which have been sent, but not answered
    msUnanswered :: !(Map ClientRequestId (NodeId, ClientRequest entry monitor NodeId)),
    msMonitored :: !(Set NodeId),
    -- | The most recent cluster view we have received
    msClusterView :: !(ClusterView NodeId)
  }

-- | Forward responses from the cluster to the session, and tell the session about
-- nodes which can't be reached.
mailbox ::
  (Serializable entry, Serializable monitor, Serializable result) =>
  TQueue (ClientResponse NodeId result) ->
  MailboxState entry monitor ->
  Process ()
mailbox recvQueue = loop
  where
    loop state =
      receiveWait
        [ match $ \(node, request) -> do
            unless (Set.member node (msMonitored state))
              $ void
              $ monitorNode node
            pure
              state
                { msUnanswered = Map.insert (requestId request) (node, request) (msUnanswered state),
                  msMonitored = Set.insert node (msMonitored state)
                },
          -- Responses arrive in batches
          match $ \responses -> do
            deliver (NonEmpty.toList responses)
            pure
              state
                { msUnanswered = foldr (Map.delete . responseRequestId) (msUnanswered state) (NonEmpty.filter isFinal responses),
                  msClusterView = Data.Foldable.foldl' latestView (msClusterView state) (fmap responsePayload responses)
                },
          match $ \(NodeMonitorNotification _ node _) -> do
            let (lost, unanswered) = Map.partition ((== node) . fst) (msUnanswered state)
            deliver
              [ Response
                  { responseRequestId = requestId request,
                    responseClusterLeader = Nothing,
                    responsePayload = NotLeader (msClusterView state)
                  }
              | (_, request) <- Map.elems lost
              ]
            pure
              state
                { msUnanswered = unanswered,
                  msMonitored = Set.delete node (msMonitored state)
                },
          matchUnknown $ pure state
        ]
        >>= loop

    deliver = liftIO . atomically . traverse_ (writeTQueue recvQueue)

    -- Client get an intermediate response when registering a monitor
    isFinal response = case responsePayload response of
      MonitorPending _ -> False
      _ -> True

    latestView current@(ClusterView currentIx _) payload =
      case payload of
        SessionRegistered _ view -> newer view
        HeartbeatEcho view _ -> newer view
        NotLeader view -> newer view
        _ -> current
      where
        newer view@(ClusterView ix _)
          | ix >= currentIx = view
          | otherwise = current

clientMailboxProcessName :: String
clientMailboxProcessName = "raft-consensus-client-inbox"

serverMailboxProcessName :: String
serverMailboxProcessName = "raft-consensus-server-inbox"

-- | Read the current session ID. This helper can be useful if you need
-- to pin information to the current client
sessionId :: ClientSession entry monitor NodeId result Process -> SessionId
sessionId = Raft.Client.sessionId

-- | Returns the smallest unacknowledged 'SequenceNum' for outstanding requests.
lowestUnacknowledgedSequenceNum :: ClientSession entry monitor NodeId result Process -> STM Process SequenceNum
lowestUnacknowledgedSequenceNum = Raft.Client.lowestUnacknowledgedSequenceNum

-- | Force-set a leader to this session.
--
-- This only tells the session where to send its next request. The session
-- already follows redirects and searches the cluster when no leader is known,
-- so this is rarely needed: it is useful if you know something the cluster
-- does not, for example from outside the cluster.
setLeader :: ClientSession entry monitor NodeId result Process -> NodeId -> Process ()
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
  ClientPendingRequest s entry monitor NodeId result Process ->
  Microseconds ->
  Process
    (Either SessionError result)
sendRequest = Raft.Client.sendRequest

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
  ClientSession entry monitor NodeId result Process ->
  monitor ->
  Process (Either SessionError result)
awaitMonitor = Raft.Client.awaitMonitor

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
  ClientSession entry monitor NodeId result Process ->
  monitor ->
  -- | The continuation is given a function to read results from the stream.
  -- This function blocks until results are available.
  (Process (NonEmpty result) -> Process a) ->
  Process (Either SessionError a)
withMonitor = Raft.Client.withMonitor
