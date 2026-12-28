{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE TemplateHaskell #-}

module Distributed.Consensus.Raft.Domain
  ( Term,
    Role (..),
    ClusterConfiguration (..),
    allNodes,
    hasQuorum,
    ClusterView (..),
    LogIndex,

    -- * Sessions and sequences
    SessionId (..),
    newSessionId,
    Nonce (..),
    SequenceNum,

    -- ** Client session state
    ClientSessionState (..),
    newClientSessionState,
    cssLowestOutstanding,
    cssNode,
    cssResponseCache,

    -- ** Read-only sequences
    ReadOnlySequenceNum,

    -- * Snapshots
    Snapshot (..),
    SnapshotMetadata (..),

    -- * State machine

    -- ** Advancing the state
    StateMachineStep (..),
    runStateMachineStep,

    -- ** Monitoring the state
    StateMachineMonitor (..),
  )
where

import Data.Binary (Binary)
import Data.Bits (xor)
import Data.Map.Strict (Map)
import Data.Set (Set)
import qualified Data.Set as Set
import Data.Word (Word64)
import GHC.Generics (Generic)
import Lens.Micro.Platform (makeLenses)
import System.Random (Uniform, mkStdGen64, uniform)

-- | Election term
newtype Term = Term Word64
  deriving stock (Generic, Eq, Ord, Show, Read)
  deriving newtype (Real, Binary, Enum, Num, Integral)

-- | The role of a node in the cluster.
data Role
  = Leader
  | Follower
  | Candidate
  | -- | Special states for nodes that aren't members of a cluster. This
    -- doesn't let them participate in elections and change their terms
    NonMember
  deriving (Eq, Show, Ord, Enum, Bounded)

-- | Represents the membership of a cluster.
--
-- In normal operations, a cluster is composed of a particular set of nodes.
-- During membership changes, the cluster is in two overlapping states;
-- one state with all of the previous members, and another state with a different, possibly
-- overlapping, set of members.
data ClusterConfiguration node
  = Simple (Set node)
  | Joint (Set node) (Set node)
  deriving (Eq, Ord, Generic, Show)

instance (Binary node) => Binary (ClusterConfiguration node)

allNodes :: (Ord node) => ClusterConfiguration node -> Set node
allNodes (Simple nodes) = nodes
allNodes (Joint nodes1 nodes2) = nodes1 `Set.union` nodes2

-- | Whether a set of nodes has a quorum based on current cluster configuration.
--
-- In the case of a joint cluster configuration, a quorum is achieved if
-- a quorum is achieves within both configurations
--
-- >>> :set -XOverloadedLists
-- >>> conf = Joint ['A', 'B', 'C'] ['A', 'C', 'D']
-- >>> hasQuorum conf ['A']
-- False
-- >>> hasQuorum conf ['A', 'B']
-- False
-- >>> hasQuorum conf ['A', 'C']
-- True
-- >>> hasQuorum (Simple ['A']) ['A']
-- True
hasQuorum :: (Ord node) => ClusterConfiguration node -> Set node -> Bool
hasQuorum (Simple members) votes = Set.size (Set.intersection members votes) > Set.size members `div` 2
hasQuorum (Joint members1 members2) votes =
  hasQuorum (Simple members1) votes
    && hasQuorum (Simple members2) votes

-- | View of cluster configuration from the point-of-view of
-- a client/admin.
--
-- In particular, 'ClusterView' has a marker of staleness,
-- to determine whether a view is stale or not
--
-- @since 0.3.0.0
data ClusterView node
  = ClusterView
      -- | Index of the most recent known cluster configuration change
      !LogIndex
      (ClusterConfiguration node)
  deriving (Eq, Ord, Generic, Show)

instance (Binary node) => Binary (ClusterView node)

-- | Uniquely identifies a session between a cluster and a client or admin, globally. This
-- value should be generated at random by the cluster.
data SessionId = SessionId Word64 Word64
  deriving (Eq, Show, Ord, Generic)

instance Binary SessionId

instance Uniform SessionId

-- | Generating a 'SessionId' from a 'Nonce'.
--
-- Note that since a client may register its session multiple times (e.g. by retrying),
-- we /want/ a deterministic function here.
newSessionId :: Nonce -> SessionId
newSessionId (Nonce hi lo) = fst (uniform (mkStdGen64 (hi `xor` lo)))

-- | Uniquely identifies a session registration between a cluster and a client or admin, globally.
-- This value should be generated at random.
data Nonce = Nonce Word64 Word64
  deriving (Eq, Show, Ord, Generic)

instance Binary Nonce

instance Uniform Nonce

-- | Incrementing sequence number for every client or admin request
-- in the same session.
newtype SequenceNum = SequenceNum Word64
  deriving stock (Eq, Ord)
  deriving newtype (Show, Real, Num, Enum, Bounded, Integral, Binary)

data ClientSessionState node result
  = ClientSessionState
  { _cssLowestOutstanding :: !SequenceNum,
    _cssNode :: !node,
    _cssResponseCache :: !(Map SequenceNum result)
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary result, Binary node) => Binary (ClientSessionState node result)

newClientSessionState :: node -> ClientSessionState node result
newClientSessionState n = ClientSessionState {_cssLowestOutstanding = 0, _cssNode = n, _cssResponseCache = mempty}

-- | Incrementing counter for each round of approval for a read-only query.
newtype ReadOnlySequenceNum = ReadOnlySequenceNum Word64
  deriving stock (Eq, Ord)
  deriving newtype (Show, Real, Num, Enum, Bounded, Integral, Binary)

-- | 'LogIndex' is an absolute position within the log.
--
-- Note that the log may not have the elements associated with a given
-- 'LogIndex' due to compaction.
newtype LogIndex = LogIndex Word64
  deriving stock (Generic, Eq, Ord, Show)
  deriving newtype (Real, Enum, Num, Binary, Integral)

-- | Metadata associated with a 'Snapshot'.
data SnapshotMetadata = SnapshotMetadata
  { smLastIncludedIndex :: !LogIndex,
    smLastIncludedTerm :: !Term
  }
  deriving (Eq, Ord, Show, Generic)

instance Binary SnapshotMetadata

-- | The state of the state machine, and the cluster configuration, as of the
-- last log entry described by 'sMetadata'.
data Snapshot node result state = Snapshot
  { sMetadata :: !SnapshotMetadata,
    sData :: !state,
    sSessionCache :: !(Map SessionId (ClientSessionState node result)),
    sCluster :: !(ClusterConfiguration node)
  }
  deriving (Eq, Ord, Show, Generic)

instance (Binary node, Binary state, Binary result) => Binary (Snapshot node state result)

-- | A state machine entry results in a step which can either read the state ('Read')
-- or mutate the state ('Transition').
--
-- The distinction is important because reading from the state can be optimized
-- differently than a mutation.
--
-- >>> data CounterOp = ReadCounter | Increment | Decrement
-- >>> :{
-- let stateMachine :: CounterOp -> StateMachineStep Int Int
--     stateMachine op = case op of
--       ReadCounter -> Read id
--       Increment -> Transition $ \st -> (succ st, succ st)
--       Decrement -> Transition $ \st -> (pred st, pred st)
-- :}
--
-- Use 'runStateMachineStep' to execute. It returns the new state, along with
-- the result:
--
-- >>> runStateMachineStep (stateMachine Increment) 41
-- (42,42)
-- >>> runStateMachineStep (stateMachine ReadCounter) 41
-- (41,41)
data StateMachineStep result state
  = -- | A read-only query over the state.
    -- Such queries can be served much faster than 'Transition's
    Read (state -> result)
  | -- | Transition the state to a new state, yielding a @result@.
    Transition (state -> (state, result))

-- | Run a step on a state, yielding the new state and the result of the step.
runStateMachineStep :: StateMachineStep result state -> state -> (state, result)
runStateMachineStep (Read runRead) st = (st, runRead st)
runStateMachineStep (Transition runTrans) st = runTrans st

-- | A 'StateMachineMonitor' is a way to monitor the @state@. This is used
-- for clients to register monitors that then notify clients when the @state@
-- has changed to an interesting value.
--
-- The inner function 'onStateTransition' takes a @state@, and the @entry@
-- that was /just/ applied to that state, such that the monitor can notify on
-- the new absolute state (based on @state@) or on the state change (based on @entry@).
--
-- The monitor is also run immediately when it is registered with 'onRegistration'.
--
-- @since 0.4.0.0
data StateMachineMonitor entry result state
  = StateMachineMonitor
  { onRegistration :: state -> Maybe result,
    onStateTransition :: entry -> state -> Maybe result
  }

makeLenses ''ClientSessionState
