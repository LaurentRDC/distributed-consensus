{-# LANGUAGE DerivingStrategies #-}

module Sequencer
  ( SequenceName (..),
    SequenceCounter (..),
    Sequences (..),
    runSequencer,
    Operation (..),
  )
where

import Data.Binary (Binary)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.String (IsString)
import Data.Text (Text)
import Data.Word (Word64)
import Distributed.Consensus.Raft (StateMachineStep (..))
import GHC.Generics (Generic)

newtype SequenceName = SequenceName {sequenceName :: Text}
  deriving (Eq, Ord, Show)
  deriving newtype (Binary, IsString)

newtype SequenceCounter = SequenceCounter {sequenceCounter :: Word64}
  deriving (Eq, Ord, Show, Enum, Num, Real, Integral)
  deriving newtype (Binary)

newtype Sequences = Sequences {counters :: Map SequenceName SequenceCounter}
  deriving (Eq, Ord, Show, Semigroup, Monoid)
  deriving newtype (Binary)

data Operation
  = Next SequenceName
  | Peek SequenceName
  deriving (Eq, Ord, Show, Generic)

instance Binary Operation

runSequencer :: Operation -> StateMachineStep SequenceCounter Sequences
runSequencer (Next seqName) = Transition $ \(Sequences st) -> case Map.lookup seqName st of
  Nothing -> (Sequences (Map.insert seqName 1 st), 0)
  Just n -> (Sequences (Map.insert seqName (succ n) st), n)
runSequencer (Peek seqName) = Read $ \(Sequences st) ->
  fromMaybe 0 (Map.lookup seqName st)
