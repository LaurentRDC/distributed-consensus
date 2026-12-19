-----------------------------------------------------------------------------

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- Simple linearizability checker based on
--
--   * M. P. Herlihy and J. M. Wing, \"/Linearizability: a correctness condition for concurrent objects/\",
--     ACM Transactions on Programming Languages and Systems. Volume 12, issue 3, pages 463 - 492.
--
-- as <https://www.josehu.com/technical/2024/07/28/on-line-linearizability-checker.html vulgarized by Guanzhou Hu>.
--
-- === How to use this module
--
-- The only useful function here is 'linearizable'. The idea is that 'linearizable' checks
-- whether it is /possible/ that the events fed to it were ever part of a linear history.
--
-- === Example
--
-- Here's an example modeling a register, where one can either @put@ a number into
-- this register, or @get@ the value from that register.
--
-- >>> import Control.Concurrent.Linearizable
-- >>> type State = Maybe Int
-- >>> type Timestamp = Int
-- >>> type Node = Char
-- >>> data Op = Put Int | Get (Maybe Int) deriving (Eq, Ord)
-- >>> :{
-- let model :: Model State Op
--     model =
--         Model
--             { initialState = Nothing
--             , apply = \op s -> case op of
--                 Put x -> pure (Just x)
--                 Get expectation
--                     | s == expectation -> pure s -- state matches expectation
--                     | otherwise -> Nothing       -- check has failed
--             }
-- :}
--
-- We then collect a history of events:
--
-- >>> :{
-- let events :: [(Node, Event Timestamp Op)]
--     events = [ ('a', Event 0 1   (Get Nothing))
--              , ('b', Event 2 3   (Put 5))
--              , ('a', Event 6 10  (Get (Just 5)))
--              , ('c', Event 12 13 (Get (Just 6))) -- impossible!
--              ]
-- :}
--
-- >>> linearizable model events
-- False
module Control.Concurrent.Linearizable
  ( linearizable,

    -- * Modeling
    Model (..),
    Event (..),
  )
where

import Data.List (sortOn)
import qualified Data.List.NonEmpty as NonEmpty
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Sequence (Seq, ViewL ((:<)))
import qualified Data.Sequence as Seq
import Data.Set (Set)
import qualified Data.Set as Set

-- | Experimental event. Note that, typically, the @operation@ type
-- parameter tracks both what was the input to the state machine,
-- as well as what was the result of the input.
data Event timestamp operation
  = Event
  { timestampReq :: timestamp,
    timestampAck :: timestamp,
    operation :: operation
  }
  deriving (Show, Eq, Ord)

-- | Model for a state machine.
--
-- The model's 'apply' function should return @Nothing@ in the case of an
-- inconsistent state.
data Model state operation
  = Model
  { initialState :: state,
    apply :: operation -> state -> Maybe state
  }

-- | Check a model for a state machine against an experimental
-- history of events. Events will be sorted appropriately before
-- linearizability is checked.
--
-- Returns 'True' if it's possible to place events in linear order
-- that is accepted by the 'Model'.
--
-- Note that checking linearizbility is NP-complete; this means that
-- 'linearizable' may take a long time, and/or require lots of resources.
-- If you can, try to break down the 'Model' into individual components.
-- For example, if you were testing the linearizability of operations
-- on a key-value store, you might want to check the
-- linearizability of events related to each key individually.
linearizable ::
  ( Ord node,
    Ord state,
    Ord timestamp
  ) =>
  Model state operation ->
  -- | Experimental history. The order of events need not be sorted in advance.
  [(node, Event timestamp operation)] ->
  Bool
linearizable model events =
  case explore model Set.empty (initialState model) pending of
    Found -> True
    NotFound _ -> False
  where
    pending =
      Pending $
        Map.fromListWith
          (flip (<>)) -- append
          [(node, Seq.singleton event) | (node, event) <- sortOn (timestampAck . snd) events]

type DeadEnds state = Set (Configuration state)

data LinearizationResult state
  = Found
  | NotFound (DeadEnds state)

explore ::
  (Ord node, Ord state, Ord timestamp) =>
  Model state operation ->
  DeadEnds state ->
  state ->
  Pending node timestamp operation ->
  LinearizationResult state
explore model deadEnds currentState pending@(Pending queues)
  | noneLeft = Found
  | configuration `Set.member` deadEnds = NotFound deadEnds
  | otherwise = markDeadEnd (tryAll deadEnds (nextEvents pending))
  where
    noneLeft = all null queues

    configuration = Configuration currentState (EventsLeft (Seq.length <$> Map.elems queues))

    markDeadEnd Found = Found
    markDeadEnd (NotFound known) = NotFound (Set.insert configuration known)

    tryAll known [] = NotFound known
    tryAll known ((event, stillPending) : others) =
      case apply model (operation event) currentState of
        Nothing -> tryAll known others
        -- Depth-first search baby!
        Just nextState -> case explore model known nextState stillPending of
          Found -> Found
          NotFound known' -> tryAll known' others

data Configuration state
  = Configuration state EventsLeft
  deriving (Eq, Ord)

-- Number of events left for each node, in node order. This is a performance optimization
-- (rather than modifying the list of events left), which gives a speedup between 10x and 200x
-- depending on the history
newtype EventsLeft = EventsLeft [Int]
  deriving (Eq, Ord)

newtype Pending node timestamp operation
  = Pending (Map node (Seq (Event timestamp operation)))

nextEvents ::
  (Ord node, Ord timestamp) =>
  Pending node timestamp operation ->
  [(Event timestamp operation, Pending node timestamp operation)]
nextEvents (Pending queues) =
  case NonEmpty.nonEmpty oldestEvents of
    Nothing -> []
    Just candidates ->
      let earliestAck = minimum (timestampAck . oldestEvent <$> candidates)
       in [ (oldestEvent candidate, Pending (Map.insert (oldestNode candidate) (laterEvents candidate) queues))
          | candidate <- NonEmpty.toList candidates,
            timestampReq (oldestEvent candidate) < earliestAck
          ]
  where
    oldestEvents =
      [ Oldest node event later
      | (node, queue) <- Map.toList queues,
        event :< later <- [Seq.viewl queue]
      ]

data Oldest node timestamp operation
  = Oldest
  { oldestNode :: node,
    oldestEvent :: Event timestamp operation,
    laterEvents :: Seq (Event timestamp operation)
  }
