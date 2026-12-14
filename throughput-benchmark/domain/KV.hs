{-# LANGUAGE DerivingStrategies #-}

-- | The state machine under test: a key-value store which only knows how to put.
module KV
  ( Operation (..),
    Revision (..),
    Store (..),
    emptyStore,
    runKV,
  )
where

import Codec.Serialise (Serialise)
import Data.ByteString (StrictByteString)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Word (Word64)
import Distributed.Consensus.Raft (StateMachineStep (..))
import GHC.Generics (Generic)

data Operation = Put !StrictByteString !StrictByteString
  deriving (Eq, Ord, Show, Generic)

instance Serialise Operation

-- Incrementing on every put
newtype Revision = Revision {revisionNumber :: Word64}
  deriving (Eq, Ord, Show)
  deriving newtype (Serialise)

data Store = Store
  { storeRevision :: !Word64,
    storeEntries :: !(Map StrictByteString StrictByteString)
  }
  deriving (Eq, Show, Generic)

instance Serialise Store

emptyStore :: Store
emptyStore = Store 0 mempty

runKV :: Operation -> StateMachineStep Revision Store
runKV (Put key value) = Transition $ \(Store revision entries) ->
  let revision' = revision + 1
   in (Store revision' (Map.insert key value entries), Revision revision')
