{-# LANGUAGE BangPatterns #-}

module Distributed.Consensus.Raft.History
  ( History (hFloor, hBase, hEntries),
    newHistory,
    record,
    trim,
    replayAfter,
  )
where

import qualified Data.Foldable as Foldable
import Data.Sequence (Seq)
import qualified Data.Sequence as Seq
import Distributed.Consensus.Raft.Domain (LogIndex)

-- | History of recent state transitions.
--
-- In order to minimize the memory usage of the history, which should
-- be rarely used, we store a base `state` and subsequence entries. This way,
-- the state can be replayed, although this is a little more expensive in terms
-- of compute.
data History entry state = History
  { hFloor :: !LogIndex,
    hBase :: !state,
    hEntries :: !(Seq (LogIndex, entry))
  }

newHistory :: LogIndex -> state -> History entry state
newHistory ix st = History {hFloor = ix, hBase = st, hEntries = Seq.empty}

record :: LogIndex -> entry -> History entry state -> History entry state
record ix entry history = history {hEntries = hEntries history Seq.|> (ix, entry)}

trim ::
  (state -> entry -> state) ->
  -- | Maximum history length
  Int ->
  History entry state ->
  History entry state
trim step maxLength history@(History _ base entries) =
  case Seq.viewr dropped of
    Seq.EmptyR -> history
    _ Seq.:> (lastDroppedIx, _) ->
      History
        { hFloor = lastDroppedIx,
          hBase = Foldable.foldl' (\st (_, entry) -> step st entry) base dropped,
          hEntries = kept
        }
  where
    (dropped, kept) = Seq.splitAt (Seq.length entries - maxLength) entries

-- | Replayed history starting right after a known 'LogIndex'. Returns 'Nothing'
-- if the history doesn't reach back far enough.
replayAfter ::
  -- | State transition
  (state -> entry -> state) ->
  -- | Replay starting just after this log index
  LogIndex ->
  History entry state ->
  Maybe [(LogIndex, entry, state)]
replayAfter step after (History floorIx base entries)
  | after < floorIx = Nothing
  | otherwise = Just $ dropWhile (\(ix, _, _) -> ix <= after) $ go base (Foldable.toList entries)
  where
    go _ [] = []
    go !st ((ix, entry) : rest) =
      let !st' = step st entry
       in (ix, entry, st') : go st' rest
