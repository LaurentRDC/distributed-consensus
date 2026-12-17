{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE LambdaCase #-}

module Distributed.Consensus.Raft.Timer
  ( Microseconds (Microseconds),
    Timer,
    newTimer,
    resetTimer,
    awaitTimer,
    pollTimer,
    isRunning,
  )
where

import Control.Concurrent.Class.MonadMVar (MonadMVar)
import Control.Concurrent.Class.MonadSTM (MonadSTM, STM, TVar, atomically, check, newTVarIO, readTVar, retry, writeTVar)
import Control.Monad (when)
import Control.Monad.Class.MonadAsync (MonadAsync)
import Control.Monad.Class.MonadTimer (MonadTimer, registerDelay)
import Data.Int (Int32)
import GHC.Generics (Generic)
import System.Random (UniformRange)

newtype Timer m
  = Timer (TVar m (Maybe (TVar m Bool)))

-- | Duration of time in microseconds.
--
-- The underlying type is a 32-bit integer, so the longest duration that
-- can be represented is a little under 36 minutes.
--
-- The canonical way to build a 'Microseconds' value is to
-- either use a literal integer, or via 'fromIntegral':
--
-- >>> 1000000 :: Microseconds
-- Microseconds 1000000
-- >>> fromIntegral (1000000 :: Int) :: Microseconds
-- Microseconds 1000000
newtype Microseconds = Microseconds Int32
  deriving stock (Eq, Ord, Show, Generic)
  deriving newtype (Real, Enum, Num, Integral, Bounded)

instance UniformRange Microseconds -- via Generic

newTimer :: (MonadSTM m) => m (Timer m)
newTimer = Timer <$> newTVarIO Nothing

resetTimer ::
  (MonadAsync m, MonadMVar m, MonadTimer m) =>
  Microseconds -> Timer m -> m ()
resetTimer (Microseconds delay) (Timer v) = do
  fired <- registerDelay (fromIntegral delay)
  atomically $ writeTVar v (Just fired)

awaitTimer :: (MonadSTM m) => Timer m -> STM m ()
awaitTimer (Timer v) = do
  readTVar v >>= maybe retry readTVar >>= check
  writeTVar v Nothing

pollTimer :: (MonadSTM m) => Timer m -> STM m Bool
pollTimer (Timer v) =
  readTVar v >>= \case
    Nothing -> pure False
    Just fired -> do
      hasFired <- readTVar fired
      when hasFired (writeTVar v Nothing)
      pure hasFired

isRunning :: (MonadSTM m) => Timer m -> STM m Bool
isRunning (Timer v) = readTVar v >>= maybe (pure False) (fmap not . readTVar)
