{-# LANGUAGE GeneralizedNewtypeDeriving #-}

module Test.StateMachine
  ( Node (..),
    State,
    Key (..),
    Command (..),
    randomCommands,
    Result (..),
    step,
  )
where

import Data.List (unfoldr)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Distributed.Consensus.Raft (StateMachineStep (..))
import System.Random (RandomGen, uniformR)
import Test.Tasty.QuickCheck (Arbitrary (arbitrary), chooseInt, elements, oneof)

-- Simple key-value store

newtype Node = Node Int
  deriving (Eq, Show, Bounded, Enum, Num, Ord, Real, Integral)

type State = Map Key Int

data Command
  = Insert Key Int
  | Delete Key
  | Get Key
  deriving (Eq, Ord, Show)

data Key = A | B | C
  deriving (Eq, Ord, Show, Enum, Bounded)

instance Arbitrary Command where
  arbitrary =
    let possibleKeys = enumFromTo minBound maxBound
     in oneof
          [ Insert <$> elements possibleKeys <*> chooseInt (0, 10),
            Delete <$> elements possibleKeys,
            Get <$> elements possibleKeys
          ]

-- | Lazy, infinite list of random commands from a generator
randomCommands :: (RandomGen g) => g -> [Command]
randomCommands = unfoldr (Just . randomCommand)
  where
    randomCommand g0 =
      let (constructor, g1) = uniformR (0 :: Int, 2) g0
          (key, g2) = uniformR (fromEnum (minBound :: Key), fromEnum (maxBound :: Key)) g1
       in case constructor of
            0 -> let (value, g3) = uniformR (0, 10) g2 in (Insert (toEnum key) value, g3)
            1 -> (Delete (toEnum key), g2)
            _ -> (Get (toEnum key), g2)

data Result
  = Value Int
  | Ok
  | Err
  deriving (Eq, Ord, Show)

step :: Command -> StateMachineStep Result State
step (Insert k v) = Transition $ \state -> (Map.insert k v state, Ok)
step (Delete k) = Transition $ \state -> (Map.delete k state, Ok)
step (Get k) = Read $ \state -> maybe Err Value (Map.lookup k state)
