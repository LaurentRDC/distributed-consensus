{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}

module Control.Distributed.STM.Internal
  ( -- * State machine
    txEngine,

    -- ** Types
    Cell (..),
    DVarId (..),
    Store,
    emptyStore,
    TxCommand (..),
    TxResult (..),
    Version,
    newest,
    Write (..),
    WriteError (..),
    writePayload,

    -- *** Notifications
    DVarUpdates (..),
    txMonitor,
  )
where

import Data.Binary (Binary)
import Data.ByteString (StrictByteString)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Set (Set)
import qualified Data.Set as Set
import Data.Word (Word64)
import Distributed.Consensus.Raft
  ( SessionId,
    StateMachineMonitor (..),
    StateMachineStep (Read, Transition),
  )
import GHC.Generics (Generic)

newtype Version = Version Clock
  deriving (Eq, Ord, Show, Enum, Bounded)
  deriving newtype (Binary)

newtype Clock = Clock Word64
  deriving (Eq, Ord, Enum, Show, Bounded, Num)
  deriving newtype (Binary)

data Cell = Cell
  { cVersion :: !Version,
    cValue :: !StrictByteString
  }
  deriving (Show, Generic)

instance Binary Cell

newest :: Map DVarId Cell -> Map DVarId Cell -> Map DVarId Cell
newest = Map.unionWith (\a b -> if cVersion a >= cVersion b then a else b)

-- | Uniquely identifies a DVar.
data DVarId = DVarId SessionId Word64
  deriving (Eq, Ord, Show, Generic)

instance Binary DVarId

data Store = Store
  { sClock :: !Clock,
    sVars :: !(Map DVarId Cell)
  }
  deriving (Show, Generic)

instance Binary Store

emptyStore :: Store
emptyStore = Store 0 mempty

data Write
  = Create StrictByteString
  | Update StrictByteString
  deriving (Show, Generic)

instance Binary Write

data WriteError
  = AlreadyExists
  | NoSuchDVar
  deriving (Show, Generic)

instance Binary WriteError

data TxCommand
  = Fetch (Map DVarId Version) (Set DVarId)
  | Commit (Map DVarId Version) (Map DVarId Write)
  deriving (Show, Generic)

instance Binary TxCommand

data TxResult
  = Values (Map DVarId Cell)
  | Rejected (Map DVarId WriteError)
  | Committed Version
  | Conflict (Map DVarId (Maybe Cell))
  deriving (Show, Generic)

instance Binary TxResult

newtype DVarUpdates
  = -- | Notify if any of the DVars have changed since the given versions
    AnyOf (Map DVarId Version)
  deriving (Generic)

instance Binary DVarUpdates

txEngine :: TxCommand -> StateMachineStep TxResult Store
txEngine (Fetch readSet vs) = Read $ \st ->
  let cs = stale st readSet
   in if Map.null cs
        then
          if all (`Map.member` sVars st) vs
            then Values $ Map.restrictKeys (sVars st) vs
            else Rejected $ Map.fromSet (const NoSuchDVar) $ Set.filter (`Map.notMember` sVars st) vs
        else Conflict cs
txEngine (Commit readSet writeSet) = Transition $ \st ->
  let cs = stale st readSet
   in if Map.null cs
        then applyWrites (succ (sClock st)) writeSet st
        else (st, Conflict cs)

txMonitor :: DVarUpdates -> StateMachineMonitor TxCommand TxResult Store
txMonitor (AnyOf seen) = StateMachineMonitor changedSince (const changedSince)
  where
    -- Also checked at registration, since the change may have happened before then
    changedSince st
      | or (Map.mapWithKey (changed st) seen) = Just $ Values $ Map.restrictKeys (sVars st) (Map.keysSet seen)
      | otherwise = Nothing
    changed st did version = maybe False ((> version) . cVersion) (Map.lookup did (sVars st))

stale :: Store -> Map DVarId Version -> Map DVarId (Maybe Cell)
stale st = Map.foldrWithKey check mempty
  where
    check tid seen acc =
      case Map.lookup tid (sVars st) of
        Just cell | cVersion cell == seen -> acc
        current -> Map.insert tid current acc

applyWrites :: Clock -> Map DVarId Write -> Store -> (Store, TxResult)
applyWrites now writeSet st
  | Map.null writeSet = (st, Committed (Version (sClock st)))
  | not (null errs) = (st, Rejected errs)
  | otherwise = (st {sClock = now, sVars = Map.union fresh (sVars st)}, Committed (Version now))
  where
    errs = Map.mapMaybeWithKey check writeSet
      where
        check tid w = case (w, Map.member tid (sVars st)) of
          (Create {}, True) -> Just AlreadyExists
          (Update {}, False) -> Just NoSuchDVar
          _ -> Nothing

    fresh = Map.map (Cell (Version now) . writePayload) writeSet

writePayload :: Write -> StrictByteString
writePayload (Create bytes) = bytes
writePayload (Update bytes) = bytes
