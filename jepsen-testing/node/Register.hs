{-# LANGUAGE DeriveGeneric #-}

module Register
  ( Command (..),
    Result (..),
    Registers,
    runCommand,
  )
where

import Data.Binary (Binary)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Distributed.Consensus.Raft (StateMachineStep (..))
import GHC.Generics (Generic)

type Registers = Map Int Int

data Command
  = ReadKey Int
  | WriteKey Int Int
  | CompareAndSwapKey
      -- | Key
      Int
      -- | Expected
      Int
      -- | New value
      Int
  deriving (Eq, Show, Generic)

instance Binary Command

data Result
  = Value (Maybe Int)
  | Written
  | CompareAndSwapSuccess
  | CompareAndSwapFailed
  deriving (Eq, Show, Generic)

instance Binary Result

runCommand :: Command -> StateMachineStep Result Registers
runCommand (ReadKey k) = Read $ \regs -> Value (Map.lookup k regs)
runCommand (WriteKey k v) = Transition $ \regs -> (Map.insert k v regs, Written)
runCommand (CompareAndSwapKey k expected new) = Transition $ \regs ->
  if Map.lookup k regs == Just expected
    then (Map.insert k new regs, CompareAndSwapSuccess)
    else (regs, CompareAndSwapFailed)
