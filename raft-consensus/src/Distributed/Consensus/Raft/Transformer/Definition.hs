{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE TemplateHaskell #-}

module Distributed.Consensus.Raft.Transformer.Definition
  ( runRaftT,
    RaftT,
    Config (..),
    simpleConfig,
    ClusterState (..),
    RaftEnv,
    implementation,
    configuration,
    eventQueue,
    persistenceQueue,
    sessionTimers,
    outboxes,
    heartBeatTimer,
    electionTimer,
    exitLock,

    -- ** Persistence batching
    PersistenceBatch (..),

    -- * Internal Raft state
    RaftState,
    initialTerm,
    initialRaftState,
    roleState,
    term,
    clusterConfiguration,
    internalState,
    stateHistory,
    votedFor,
    commandLog,
    commitIndex,
    lastApplied,
    latestClusterConfiguration,
    pendingConfigurationIndex,
    snapshotInProgress,
    clientSessions,
    randomGen,

    -- ** Role-specific state
    RoleState (..),
    role,
    leaderState,

    -- ** Leader state
    LeaderState,
    newLeaderState,
    followerProgress,
    durableIndex,
    currentClientRequests,
    pendingReadRequests,
    readOnlySequenceNum,
    readOnlySeqBroadcast,
    pendingMonitors,

    -- ** Follower state
    FollowerState (FollowerState),
    newFollowerState,
    followerLeader,
    followerPreVotes,

    -- ** Candidate state
    CandidateState (..),
    candidateVotes,

    -- ** Replication progress of followers
    FollowerProgress,
    newFollowerProgress,
    nextIndex,
    matchIndex,
    replicating,

    -- ** Read-only client requests
    PendingRead (..),
    pendingReadTerm,
    pendingReadLogIndex,
    pendingReadClient,
    pendingReadLeaderAcknowledgedBy,
    pendingReadSequenceNum,
    pendingReadProjection,

    -- ** Client monitors
    PendingMonitor (..),
    MonitorLifecycle (..),
    pendingMonitorClient,
    pendingMonitorUpTo,
    pendingMonitorMonitor,
    pendingMonitorLifecycle,

    -- * Generic helpers
    ask,
    asks,
    local,
    state,
    get,
    put,
    modify,
    gets,
  )
where

import Control.Concurrent.Class.MonadSTM
  ( TMVar,
    TQueue,
    TVar,
    newEmptyTMVarIO,
    newTQueueIO,
    newTVarIO,
  )
import Control.Monad.Class.MonadSTM (MonadSTM)
import Control.Monad.IO.Class (MonadIO)
import Control.Monad.Trans.RWS.CPS
  ( RWST,
    ask,
    asks,
    evalRWST,
    get,
    gets,
    local,
    modify,
    put,
    state,
  )
import Data.Map.Strict (Map)
import Data.Set (Set)
import qualified Data.Set as Set
import Data.Word (Word64)
import Distributed.Consensus.Raft.Client (ClientRequestId)
import Distributed.Consensus.Raft.Domain
  ( ClientSessionState,
    ClusterConfiguration (..),
    LogIndex,
    ReadOnlySequenceNum,
    Role (..),
    SessionId,
    Term,
  )
import Distributed.Consensus.Raft.History (History, newHistory)
import Distributed.Consensus.Raft.Implementation
  ( Event (..),
    Implementation,
    LogEntry,
  )
import Distributed.Consensus.Raft.Log (Log, newLog)
import Distributed.Consensus.Raft.Messaging.Outbox (Outbox)
import Distributed.Consensus.Raft.Timer (Microseconds, Timer, newTimer)
import Lens.Micro.Platform (Traversal', makeLenses)
import System.Random (StdGen, mkStdGen64)
import System.Random.Stateful (randomIO)

type RaftT entry monitor node result state m =
  -- Note: using RWST prevents to use the `MonadAsync`, `MonadSTM`, ...
  -- classes.
  -- The alternative would be to keep the 'RaftState' in a mutable variable
  -- (e.g. 'MVar'), but it's not clear how much of a performance or usability
  -- downgrade this would be.
  RWST
    (RaftEnv entry monitor node result state m)
    ()
    (RaftState entry node result state)
    m

-- | How a server starts up with respect to a cluster.
data ClusterState node
  = -- | Lone node, not in a cluster. This 'ClusterState' is useful if you want
    -- to start up a Raft server and have it join an existing cluster.
    LoneNode
  | -- | Node in cluster. The cluster configuration can be empty,
    -- in which case this cluster has a single node
    InCluster (Set node)

data FollowerProgress
  = FollowerProgress
  { _nextIndex :: !LogIndex,
    _matchIndex :: !LogIndex,
    -- | Whether the follower has acked at least an @AppendEntries@ in this term.
    -- If this is the case, then we can assume that the follower is live and
    -- advance @nextIndex@ optimistically.
    _replicating :: !Bool
  }

newFollowerProgress :: LogIndex -> FollowerProgress
newFollowerProgress next = FollowerProgress next 0 False

data LeaderState entry node result state = LeaderState
  { _followerProgress :: !(Map node FollowerProgress),
    -- | Highest log index known to be persisted by this node as the leader.
    -- Only entries up to this index count the leader towards their quorum.
    --
    -- Tracking this allows to persist entries to disk concurrently.
    _durableIndex :: !LogIndex,
    _currentClientRequests :: !(Map ClientRequestId node),
    _pendingReadRequests :: !(Map ClientRequestId (PendingRead node result state)),
    -- | Counter incremented on each incoming read-only query. This counter allows to know
    -- when a heartbeat counts to acknowledge a read-only request (or was already
    -- in-flight, for example)
    _readOnlySequenceNum :: !ReadOnlySequenceNum,
    -- | Value of '_readOnlySequenceNum' when an @AppendEntries@ RPC or heartbeat was last
    -- broadcast.
    _readOnlySeqBroadcast :: !ReadOnlySequenceNum,
    _pendingMonitors :: !(Map ClientRequestId (PendingMonitor entry node result state))
  }

newLeaderState ::
  Map node FollowerProgress ->
  LogIndex ->
  LeaderState entry node result state
newLeaderState progress durable =
  LeaderState
    { _followerProgress = progress,
      _durableIndex = durable,
      _currentClientRequests = mempty,
      _pendingReadRequests = mempty,
      _readOnlySequenceNum = 0,
      _readOnlySeqBroadcast = 0,
      _pendingMonitors = mempty
    }

data FollowerState node = FollowerState
  { _followerLeader :: !(Maybe node),
    _followerPreVotes :: !(Set node)
  }

newFollowerState :: Maybe node -> FollowerState node
newFollowerState leader = FollowerState {_followerLeader = leader, _followerPreVotes = Set.empty}

newtype CandidateState node = CandidateState
  { _candidateVotes :: Set node
  }

data RoleState entry node result state
  = LR !(LeaderState entry node result state)
  | FR !(FollowerState node)
  | CR !(CandidateState node)
  | NMR

role :: RoleState entry node result state -> Role
role = \case
  LR _ -> Leader
  FR _ -> Follower
  CR _ -> Candidate
  NMR -> NonMember

data RaftState entry node result state = RaftState
  { _roleState :: !(RoleState entry node result state),
    _term :: !Term,
    _clusterConfiguration :: !(ClusterConfiguration node),
    _internalState :: !state,
    -- | Recent state transitions, such that clients watching for state
    -- changes can be caught up on the ones they missed.
    _stateHistory :: !(History entry state),
    _votedFor :: !(Maybe node),
    _commandLog :: !(Log (LogEntry entry node) node),
    _commitIndex :: !LogIndex,
    _lastApplied :: !LogIndex,
    _latestClusterConfiguration :: !LogIndex,
    -- | Until this log index has been applied, a cluster configuration
    -- change should not be started, possibly because another cluster
    -- configuration change is ongoing.
    _pendingConfigurationIndex :: !LogIndex,
    -- | 'True' if a snapshot is currently being written to storage, which is done asynchronously.
    _snapshotInProgress :: !Bool,
    _clientSessions :: !(Map SessionId (ClientSessionState node result)),
    _randomGen :: !StdGen
  }

-- | A pending read-only request isn't part of the
-- log, so we need a little bit of extra metadata
data PendingRead node result state = PendingRead
  { _pendingReadTerm :: !Term,
    _pendingReadLogIndex :: !LogIndex,
    _pendingReadClient :: !node,
    _pendingReadSequenceNum :: !ReadOnlySequenceNum,
    -- After the request is accepted by the leader,
    -- we store nodes that have acknowledged us as the leader
    -- here. Once `hasQuorum` is reached, we can reply
    _pendingReadLeaderAcknowledgedBy :: !(Set node),
    _pendingReadProjection :: state -> result
  }

data MonitorLifecycle
  = OneShot
  | Stream
  deriving (Eq, Ord, Enum, Bounded)

data PendingMonitor entry node result state = PendingMonitor
  { _pendingMonitorClient :: !node,
    _pendingMonitorUpTo :: !LogIndex,
    _pendingMonitorMonitor :: entry -> state -> Maybe result,
    _pendingMonitorLifecycle :: !MonitorLifecycle
  }

initialTerm :: Term
initialTerm = 1

initialRaftState ::
  RoleState entry node result state ->
  -- | Random number generator seed
  Word64 ->
  -- | Initial cluster configuration
  Set node ->
  -- | Initial internal state
  state ->
  RaftState entry node result state
initialRaftState initRole seed clusterConf initialState =
  RaftState
    { _roleState = initRole,
      _term = initialTerm,
      _clusterConfiguration = Simple clusterConf,
      _internalState = initialState,
      _stateHistory = newHistory 0 initialState,
      _votedFor = Nothing,
      _commandLog = newLog,
      _commitIndex = 0,
      _lastApplied = 0,
      _latestClusterConfiguration = 0,
      _pendingConfigurationIndex = 0,
      _snapshotInProgress = False,
      _clientSessions = mempty,
      -- We use mkStdGen64 for reproducibility across 32-bit and 64-bit architectures
      _randomGen = mkStdGen64 seed
    }

-- | Represents a batch of entries to persist,
-- including metadata necessary to update the state
-- once the write has completed
data PersistenceBatch entry node
  = PersistenceBatch
  { pbTerm :: !Term,
    pbEdgeLogIndex :: !LogIndex,
    pbEntries :: ![(Term, LogIndex, LogEntry entry node)]
  }

instance Semigroup (PersistenceBatch entry node) where
  (PersistenceBatch _ _ e1) <> PersistenceBatch t2 l2 e2 =
    PersistenceBatch t2 l2 (e1 <> e2)

runRaftT ::
  ( Ord node,
    MonadSTM m
  ) =>
  Config node ->
  ClusterState node ->
  state ->
  Implementation entry monitor node result state m ->
  RaftT entry monitor node result state m a ->
  m a
runRaftT config startingState internalState impl f = do
  queue <- newTQueueIO
  persistQueue <- newTQueueIO
  sess <- newTVarIO mempty
  boxes <- newTVarIO mempty
  hbTimer <- newTimer
  elTimer <- newTimer
  exitLock <- newEmptyTMVarIO
  let (members, initRole) = case startingState of
        LoneNode -> (mempty, NMR)
        InCluster cluster -> (Set.insert (nodeId config) cluster, FR (newFollowerState Nothing))
  fst
    <$> evalRWST
      f
      ( RaftEnv
          { _configuration = config,
            _implementation = impl,
            _eventQueue = queue,
            _persistenceQueue = persistQueue,
            _sessionTimers = sess,
            _outboxes = boxes,
            _heartBeatTimer = hbTimer,
            _electionTimer = elTimer,
            _exitLock = exitLock
          }
      )
      (initialRaftState initRole (randomSeed config) members internalState)

data RaftEnv entry monitor node result state m
  = RaftEnv
  { _configuration :: !(Config node),
    _implementation :: !(Implementation entry monitor node result state m),
    _eventQueue :: TQueue m (Event entry monitor node result state),
    _persistenceQueue :: TQueue m (PersistenceBatch entry node),
    _sessionTimers :: TVar m (Map SessionId (Timer m)),
    _outboxes :: !(TVar m (Map node (Outbox entry node result state m))),
    -- Handle to a thread which will send a heartbeat timeout
    -- event after the appropriate amount of time.
    _heartBeatTimer :: Timer m,
    _electionTimer :: Timer m,
    _exitLock :: TMVar m ()
  }

-- | Simplest configuration with good defaults:
--
-- * Election range between 1s and 2s
-- * Heartbeat timeout of 100ms
-- * Random seed
-- * Keep 100 000 log entries before compaction
simpleConfig :: (MonadIO m) => node -> m (Config node)
simpleConfig node = do
  seed <- randomIO
  pure $
    Config
      { nodeId = node,
        electionTimeoutRange = (1_000_000, 2_000_000),
        heartBeatTimeout = 100_000,
        randomSeed = seed,
        maxLogLength = Just 100_000,
        maxHistoryLength = Just 100_000
      }

-- | Runtime configuration for a Raft server.
--
-- You should use 'simpleConfig' if you don't have strong opinions
-- on the configuration values.
data Config node
  = Config
  { -- | Identification for the node
    nodeId :: !node,
    -- | Inclusive range of election timeouts. The actual election timeout will be
    -- chosen at random, with a uniform probability distribution in the range.
    electionTimeoutRange :: !(Microseconds, Microseconds),
    -- | Heartbeat timeout.
    heartBeatTimeout :: !Microseconds,
    -- | Random seed for the generation of election timeouts.
    --
    -- Make sure to not re-use a seed across servers. Re-using the same seed
    -- on multiple Raft servers will lead to permanently-split votes, rendering
    -- the cluster unable to process any requests.
    randomSeed :: !Word64,
    -- | If provided, once the log on any node
    -- reaches this length, a snapshot is produced
    -- for log compaction. If @Nothing@, snapshotting
    -- is disabled.
    maxLogLength :: Maybe Int,
    -- | If provided, a history of up to this many state transitions is kept, so that
    -- clients that are listening for state changes can recover from a failed leader.
    -- To do so, the history must span the failure and recovery.
    --
    -- If @Nothing@, no history is kept.
    --
    -- @since 0.4.0.0
    maxHistoryLength :: Maybe Int
  }

makeLenses ''RaftEnv
makeLenses ''RaftState
makeLenses ''LeaderState
makeLenses ''FollowerState
makeLenses ''CandidateState
makeLenses ''FollowerProgress
makeLenses ''PendingRead
makeLenses ''PendingMonitor

leaderState :: Traversal' (RaftState entry node result state) (LeaderState entry node result state)
leaderState f st = case _roleState st of
  LR leader -> (\leader' -> st {_roleState = LR leader'}) <$> f leader
  _ -> pure st
