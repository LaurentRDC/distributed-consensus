{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE ExistentialQuantification #-}

module Distributed.Consensus.Raft.Implementation
  ( -- * Protocol implementation
    Implementation (..),
    Networking (..),
    Persistence (..),

    -- ** Helpers
    nullTracer,
    ephemeralPersistence,

    -- * Types
    LogEntry (..),
    Command (..),
    AppendEntries (..),
    ApplyResponse (..),
    CommandResponse (..),
    MonitorResponse (..),
    SessionRegistrationResponse (..),
    AppendEntriesResult (..),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    ClusterMembershipRequest (..),
    ClusterMembershipResult (..),
    ClusterMembershipError (..),
    RequestVote (..),
    RequestVoteResult (..),
    AdminRequest,
    Event (..),
    RPC (..),
    RPCResult (..),
    EventContext (..),
    RaftTrace (..),
  )
where

import Data.Binary (Binary)
import Data.List.NonEmpty (NonEmpty)
import Data.Sequence (Seq)
import Distributed.Consensus.Raft.Domain
  ( ClusterConfiguration (..),
    LogIndex,
    ReadOnlySequenceNum,
    SequenceNum,
    SessionId,
    Snapshot,
    SnapshotMetadata,
    StateMachineMonitor,
    StateMachineStep,
    Term,
  )
import Distributed.Consensus.Raft.Domain.Admin (AdminRequest, AdminResponse)
import Distributed.Consensus.Raft.Domain.Client (ClientRequest, ClientRequestId, ClientResponse)
import Distributed.Consensus.Raft.Log (Log)
import Distributed.Consensus.Raft.Messaging (ResponsePayload)
import GHC.Generics (Generic)

-- | Implementation of the Raft protocol.
--
-- There are four categories of things that need an implementation:
--
-- * Persistence: how are values persisted durably?
-- * State machine: given an @entry@, how does the @state@ evolve?
-- * Networking: how are nodes communicating?
-- * Tracing: how is debugging information traced?
data Implementation entry monitor node result state m = Implementation
  { persistence :: Persistence entry node result state m,
    stateMachine :: entry -> StateMachineStep result state,
    -- | How to register a monitor.
    --
    -- If you do not with to use this feature, set the type paramater
    -- @monitor :: 'Data.Void.Void'@ and @stateMonitor = 'Data.Void.absurd'@.
    -- This makes it so it's impossible to even contruct an input value to 'stateMonitor'
    --
    -- @since 0.4.0.0
    stateMonitor :: monitor -> StateMachineMonitor entry result state,
    networking :: Networking entry monitor node result state m,
    -- | Event tracer. This is mostly useful for testing and debugging.
    --
    -- You can turn tracing off using 'nullTracer'
    tracer :: RaftTrace entry monitor node result state -> m ()
  }

-- | Ignore 'RaftTrace' events
nullTracer :: (Applicative m) => RaftTrace entry monitor node result state -> m ()
nullTracer _ = pure ()

-- | Networking implementation.
--
-- See @raft-consensus-distributed-process@ for an implementation that fits
-- in the Cloud Haskell ecosystem.
--
-- If you want to implement your own 'Networking', you might want to use serialization
-- instances provided in other helper packages, such as @raft-consensus-serialise-instances@.
data Networking entry monitor node result state m = Networking
  { -- | Send a remote procedure call to another Raft node.
    --
    -- The 'Networking' layer is responsible for some networking-specific logic.
    -- In particular, an 'InstallSnapshot' call is expected to carry a whole
    -- snapshot, which may be far too large to be carried by one message. Any
    -- chunking of 'InstallSnapshot' is expected to be done under the hood, since
    -- the chunking-specifics are intrinsically tied to the transport properties.
    --
    -- Concretely, if sending a whole 'Snapshot' is expensive in the transport,
    -- you will need to chunk the bytes of the serialized 'Snapshot', and send
    -- these chunks over separate messages. While a particular 'Snapshot' is
    -- being sent, any other call to 'sendRPC' for another 'Snapshot' should
    -- be a no-op, while calls for other message types in separate threads should
    -- go through.
    --
    -- Of course, 'receiveRPC' must also be able to reconstruct the 'InstallSnapshot'
    -- message, while being able to receive other messages in the meantime.
    sendRPC :: node -> RPC entry node result state -> m (),
    -- | Send the result of a remote procedure call to another Raft node.
    sendRPCResult :: node -> RPCResult node result -> m (),
    -- | Send a response to a client.
    sendClientResponse :: node -> ClientResponse node result -> m (),
    -- | Send a response to an administrator.
    sendAdminResponse :: node -> AdminResponse node -> m (),
    -- | Receive a remote procedure call.
    --
    -- As the type implies, this call should /block/ until a message is ready.
    receiveRPC :: m (RPC entry node result state),
    -- | Receive the result of a remote procedure call.
    --
    -- As the type implies, this call should /block/ until a message is ready.
    receiveRPCResult :: m (RPCResult node result),
    -- | Receive client requests.
    --
    -- This call should block until at least one request is available. If
    -- your software stack allows for it, queueing requests allows
    -- for pipelined processing which is much more efficient.
    receiveClientRequests :: m (NonEmpty (ClientRequest entry monitor node)),
    -- | Receive a request from an administrator.
    --
    -- As the type implies, this call should /block/ until a message is ready.
    receiveAdminRequest :: m (AdminRequest node)
  }

-- | Persistence implementation.
--
-- This is broken out into its own type so that it can be provided cleanly by
-- third-party packages. For example, see the @raft-consensus-wal@ package.
--
-- If you want to implement your own 'Persistence', you might want to use serialization
-- instances provided in other helper packages, such as @raft-consensus-serialise-instances@.
data Persistence entry node result state m = Persistence
  { -- | Read log entries, starting from and including, a given 'LogIndex'
    readLogEntriesFrom :: node -> LogIndex -> m [(Term, LogIndex, LogEntry entry node)],
    -- | Write log entries durably.
    --
    -- Note that the writes need to support overwriting. In the normal course
    -- of running a Raft node, the log may need to be updated. This means that
    -- a previously seen '(Term, LogIndex)' may be written again. Only the most recently
    -- written entry should be surfaced by 'readLogEntriesFrom'.
    --
    -- This function also receives the node identification (of type @node@), which
    -- allows to persist data in a shared location for multiple nodes
    -- (e.g. in a remote database)
    writeLogEntry :: node -> [(Term, LogIndex, LogEntry entry node)] -> m (),
    -- | Truncate log entries starting, and including, the provided log index.
    --
    -- Note that not all storage technologies support truncation. For example,
    -- write-ahead logs cannot implement truncation. However, the goal is that
    -- any "truncation" results in entries with this 'LogIndex' and later ones
    -- to not be returned by 'readLogEntriesFrom'.
    truncateLogEntriesFrom :: node -> LogIndex -> m (),
    -- | Read the last persisted term. In case this is not known (for example, on a
    -- first boot), then the term should be @0@.
    readTerm :: node -> m Term,
    -- | Write the current term durably.
    --
    -- This function also receives the node identification (of type @node@), which
    -- allows to persist data in a shared location for multiple nodes
    -- (e.g. in a remote database)
    writeTerm :: node -> Term -> m (),
    -- | Read the node for which /this/ node has voted, for a given term, if known.
    readVotedFor :: node -> Term -> m (Maybe node),
    -- | Write this node's vote for the current term, durably.
    --
    -- This function also receives the node identification (of type @node@), which
    -- allows to persist data in a shared location for multiple nodes
    -- (e.g. in a remote database)
    writeVotedFor :: node -> Term -> Maybe node -> m (),
    -- | Read the most recent snapshot, if one exists.
    readSnapshot :: node -> m (Maybe (Snapshot node result state)),
    -- | Write a snapshot durably.
    --
    -- This function also receives the node identification (of type @node@), which
    -- allows to persist data in a shared location for multiple nodes
    -- (e.g. in a remote database)
    writeSnapshot :: node -> Snapshot node result state -> m (),
    -- | Read the last persisted commit index. A default value of @0@ should be
    -- returned if the commit index was never persisted
    readCommitIndex :: node -> m LogIndex,
    -- | Write the node's commit index. Note that this does
    -- not need to be durable; storing the commit index is a startup performance
    -- optimization.
    writeCommitIndex :: node -> LogIndex -> m ()
  }

-- | This 'Persistence' implementation does absolutely nothing.
--
-- Only use this for testing. If a node crashes and restarts without memory
-- of its state, it may vote again leading to multiple leaders in a single
-- cluster, which would be catastrophic.
--
-- An alternative would be for a node's identity (the @node@ type variable)
-- to never be re-used. In this case, it would be perfectly fine to restart
-- with an empty state.
ephemeralPersistence :: (Applicative m) => Persistence entry node result state m
ephemeralPersistence =
  Persistence
    { readLogEntriesFrom = \_ _ -> pure [],
      writeLogEntry = \_ _ -> pure (),
      truncateLogEntriesFrom = \_ _ -> pure (),
      readTerm = \_ -> pure 0,
      writeTerm = \_ _ -> pure (),
      readVotedFor = \_ _ -> pure Nothing,
      writeVotedFor = \_ _ _ -> pure (),
      readSnapshot = \_ -> pure Nothing,
      writeSnapshot = \_ _ -> pure (),
      readCommitIndex = \_ -> pure 0,
      writeCommitIndex = \_ _ -> pure ()
    }

-- | A 'Command' comes from clients
data Command entry
  = Command
      !ClientRequestId
      -- | Lowest sequence number the client has received a response for
      !SequenceNum
      !entry
  deriving (Eq, Show, Ord, Generic)

instance (Binary entry) => Binary (Command entry)

-- | A 'LogEntry' is anything which gets persisted
-- in the replicated log. This includes client commands,
-- but also leadership changes (which are no-op entries)
-- and cluster membership changes.
data LogEntry entry node
  = LogEntryCommand (Command entry)
  | LogEntryLeaderChange
  | LogEntryMembershipChange (ClusterConfiguration node)
  | LogEntrySessionRegistered !ClientRequestId !SessionId node
  | LogEntrySessionExpired !SessionId
  deriving (Eq, Show, Ord, Generic)

instance (Binary node, Binary entry) => Binary (LogEntry entry node)

data ApplyResponse node result
  = CR (CommandResponse result)
  | MR (MonitorResponse node result)
  | SRR SessionRegistrationResponse

data CommandResponse result
  = CommandResponse
      !result
      !ClientRequestId
  deriving (Eq, Show, Ord)

data MonitorResponse node result
  = MonitorResponse
      -- | The client to notify
      !node
      !(ResponsePayload node result)
      !ClientRequestId

data SessionRegistrationResponse
  = SessionRegistrationResponse
      !SessionId
      !ClientRequestId
  deriving (Eq, Show, Ord)

data AppendEntries entry node = AppendEntries
  { aeLeaderTerm :: !Term,
    aeLeaderNode :: !node,
    aePreviousLogIndex :: !LogIndex,
    aePreviousLogTerm :: !Term,
    aeEntries :: !(Seq (Term, LogEntry entry node)),
    aeCommitIndex :: !LogIndex,
    aeReadOnlySeqNum :: !ReadOnlySequenceNum
  }
  deriving (Eq, Show, Ord, Generic)

instance (Binary node, Binary entry) => Binary (AppendEntries entry node)

data AppendEntriesResult node result = AppendEntriesResult
  { aerCurrentTerm :: !Term,
    aerNode :: !node,
    aerMatch :: !Bool,
    aerNewEntryLogIndex :: !LogIndex,
    aerPrevLogIndex :: !LogIndex,
    aerReadOnlySeqNum :: !ReadOnlySequenceNum
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node, Binary result) => Binary (AppendEntriesResult node result)

data InstallSnapshot node result state = InstallSnapshot
  { isLeaderTerm :: !Term,
    isLeaderNode :: !node,
    isSnapshot :: !(Snapshot node result state)
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node, Binary result, Binary state) => Binary (InstallSnapshot node result state)

data InstallSnapshotResult node = InstallSnapshotResult
  { isrTerm :: !Term,
    isrNode :: !node,
    isrSnapshotMetadata :: !SnapshotMetadata
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node) => Binary (InstallSnapshotResult node)

data ClusterMembershipRequest node
  = ClusterMembershipJoinRequest node
  | ClusterMembershipLeaveRequest node
  deriving (Eq, Ord, Show, Generic)

instance (Binary node) => Binary (ClusterMembershipRequest node)

data ClusterMembershipError node
  = -- | carries the node that replied, not the leader
    ClusterMembershipNoKnownLeader node
  | OngoingClusterMembershipChange node
  deriving (Eq, Show, Ord, Generic)

instance (Binary node) => Binary (ClusterMembershipError node)

data ClusterMembershipResult node
  = ClusterMembershipJoinResult (Either (ClusterMembershipError node) node)
  | ClusterMembershipLeaveResult (Either (ClusterMembershipError node) node)
  deriving (Eq, Ord, Show, Generic)

instance (Binary node) => Binary (ClusterMembershipResult node)

data RequestVote node
  = RequestVote
  { rvCandidateTerm :: !Term,
    rvCandidateNode :: !node,
    rvCandidateLastLogEntryIndex :: !LogIndex,
    rvCandidateLastLogEntryTerm :: !Term,
    rvPreVote :: !Bool
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node) => Binary (RequestVote node)

data RequestVoteResult node
  = RequestVoteResult
  { rvrVoterNode :: !node,
    rvrVoterTerm :: !Term,
    rvrVoteGranted :: !Bool,
    rvrPreVote :: !Bool
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node) => Binary (RequestVoteResult node)

data RPC entry node result state
  = AE (AppendEntries entry node)
  | IS (InstallSnapshot node result state)
  | CM (ClusterMembershipRequest node)
  | RV (RequestVote node)
  deriving (Eq, Ord, Show, Generic)

instance (Binary node, Binary entry, Binary result, Binary state) => Binary (RPC entry node result state)

data RPCResult node result
  = AER (AppendEntriesResult node result)
  | ISR (InstallSnapshotResult node)
  | CMR (ClusterMembershipResult node)
  | RVR (RequestVoteResult node)
  deriving (Eq, Ord, Show, Generic)

instance (Binary node, Binary result) => Binary (RPCResult node result)

data Event entry monitor node result state
  = EventElectionTimeout
  | EventHeartBeatTimeout
  | EventIncomingClientRequest (NonEmpty (ClientRequest entry monitor node))
  | EventRPC (RPC entry node result state)
  | EventRPCResult (RPCResult node result)
  | EventAdminRequest (AdminRequest node)
  | EventSnapshotPersisted (Snapshot node result state)
  | EventLogPersisted !Term !LogIndex
  | EventSessionExpired !SessionId
  deriving (Eq, Show)

data EventContext node
  = EventContext !Term !node
  deriving (Eq)

instance (Show node) => Show (EventContext node) where
  show (EventContext term node) = "[Term=" <> show term <> " | node=" <> show node <> "]"

data RaftTrace entry monitor node result state
  = StateRestored (EventContext node) (Maybe node) (Log (LogEntry entry node) node)
  | LeaderElected (EventContext node)
  | VotedFor (EventContext node) !Term node
  | VoteRequestedBy (EventContext node) !Term node
  | VoteGrantedFrom (EventContext node) node
  | VoteDeniedFrom (EventContext node) node
  | BecameCandidate (EventContext node)
  | BecameFollower (EventContext node)
  | BecameNonMember (EventContext node)
  | EventReceived (EventContext node) (Event entry monitor node result state)
  | SplitElection (EventContext node)
  | ElectionTriggered (EventContext node)
  | ClientSessionRegistered (EventContext node) !SessionId
  | ClientSessionExpired (EventContext node) !SessionId
  | -- | Command received by the leader node. If the command needs to be redirected
    --    to another node, this event is not emitted
    -- All Commands should have the same request ID
    CommandReceived (EventContext node) !ClientRequestId !SequenceNum entry
  | CommandResultResponded (EventContext node) (CommandResponse result)
  | MonitorRegistered (EventContext node) !ClientRequestId !LogIndex
  | MonitorTriggered (EventContext node) !ClientRequestId !LogIndex
  | SessionRegistrationReceived (EventContext node) !ClientRequestId !SessionId !node
  | SessionRegistrationResponded (EventContext node) !SessionRegistrationResponse
  | -- TODO: better traching of new joining/leaving cluster
    MembershipChangeInitiated (EventContext node)
  | MembershipChangeCompleted (EventContext node)
  | AdminRequestReceived (EventContext node) (AdminRequest node)
  | JoinedCluster (EventContext node)
  | LeftCluster (EventContext node)
  | CommitIndexIncreasedTo (EventContext node) !LogIndex
  | LogEntryAppended (EventContext node) !Term !LogIndex (LogEntry entry node)
  | ReadOnlyQueryQueued (EventContext node) !LogIndex entry
  | LastLogIndexChangedTo (EventContext node) !LogIndex
  | LogEntryApplied (EventContext node) !Term !LogIndex entry
  | MembershipChangeApplied (EventContext node) (ClusterConfiguration node)
  | -- | A leader was asked for a membership change that its committed
    -- configuration already satisfies, so it did nothing.
    MembershipChangeAlreadySettled (EventContext node) node
  | LastAppliedIndexIncreasedTo (EventContext node) !LogIndex
  | SnapshotApplied (EventContext node) !SnapshotMetadata
  | GracefulShutdown (EventContext node)
  | -- | The following event is emitted by the fault injector
    -- in deterministic simulation tests. Users should not rely
    -- on tracing this event in production.
    Crashed node
  deriving (Eq, Show)
