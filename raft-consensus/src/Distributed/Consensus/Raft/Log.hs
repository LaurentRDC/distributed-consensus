{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}

module Distributed.Consensus.Raft.Log
  ( -- * Log
    Log (lEntries, lSnapshotMetadata),
    buildLog,
    newLog,

    -- ** Reading the log
    logEntries,
    lastLogIndex,
    lastLogInfo,
    (!?),
    Lookup (..),
    relativeIndex,
    absoluteIndex,

    -- ** Modifying the log
    append,
    extend,
    keepEntriesUpTo,
    applySnapshot,

    -- ** Log reconciliation
    Reconciliation (..),
    reconcile,
  )
where

import Data.Maybe (fromMaybe)
import Data.Sequence (Seq)
import qualified Data.Sequence as Seq
import Distributed.Consensus.Raft.Domain (LogIndex, SnapshotMetadata (..), Term)
import GHC.Generics (Generic)

-- | 'RelativeLogIndex' is a relative position within the 'Log'. It is
-- specified with respect to the snapshot.
newtype RelativeLogIndex = RelativeLogIndex LogIndex
  deriving stock (Generic, Eq, Ord, Show)
  deriving newtype (Real, Enum, Num, Integral)

data Log entry node = Log
  { lEntries :: !(Seq (Term, LogIndex, entry)),
    lSnapshotMetadata :: !SnapshotMetadata,
    -- Metadata stored for performance reasons
    lLastIndex :: !LogIndex,
    lLastTerm :: !Term
  }
  deriving (Eq, Show)

buildLog :: Seq (Term, LogIndex, entry) -> Maybe SnapshotMetadata -> Log entry node
buildLog entries mMetadata =
  let metadata = fromMaybe (SnapshotMetadata 0 0) mMetadata
   in Log
        { lEntries = entries,
          lSnapshotMetadata = metadata,
          lLastIndex = smLastIncludedIndex metadata + fromIntegral (length entries),
          lLastTerm = case Seq.viewr entries of
            Seq.EmptyR -> smLastIncludedTerm metadata
            _ Seq.:> (lastTerm, _, _) -> lastTerm
        }

relativeIndex :: Log entry node -> LogIndex -> RelativeLogIndex
relativeIndex (Log _ ((SnapshotMetadata !lastIx _)) _ _) !ix = RelativeLogIndex $ ix - lastIx
{-# INLINEABLE relativeIndex #-}

absoluteIndex :: Log entry node -> RelativeLogIndex -> LogIndex
absoluteIndex (Log _ ((SnapshotMetadata !lastIx _)) _ _) (RelativeLogIndex !ix) = ix + lastIx
{-# INLINEABLE absoluteIndex #-}

append :: Log entry node -> (Term, entry) -> Log entry node
Log es sn lst _ `append` (!term, !newEntry) = Log (es Seq.|> (term, succ lst, newEntry)) sn (succ lst) term
{-# INLINEABLE append #-}

extend :: Log entry node -> Seq (Term, entry) -> Log entry node
Log es sn lst lt `extend` !newEntries =
  Log
    (es Seq.>< Seq.zipWith (\ix (t, e) -> (t, ix, e)) indices newEntries)
    sn
    (lst + fromIntegral (Seq.length newEntries))
    newLastTerm
  where
    indices = Seq.fromList $ take (length newEntries) [succ lst ..]
    newLastTerm = case Seq.viewr newEntries of
      Seq.EmptyR -> lt
      (_ Seq.:> (t, _)) -> t
{-# INLINEABLE extend #-}

-- | Truncate the log so that it retains only the entries up to, and including,
-- the absolute index @ix@.
keepEntriesUpTo :: Log entry node -> LogIndex -> Log entry node
log'@(Log es sn@((SnapshotMetadata lastIx lastSnapshotTerm)) lst _) `keepEntriesUpTo` ix
  -- Nothing to truncate
  | ix >= lst = log'
  | ix <= lastIx = Log Seq.empty sn lastIx lastSnapshotTerm
  | otherwise =
      let kept = Seq.take (fromIntegral $ relativeIndex log' ix) es
          term = case Seq.viewr kept of
            Seq.EmptyR -> lastSnapshotTerm
            _ Seq.:> (keptLastTerm, _, _) -> keptLastTerm
       in Log kept sn ix term

data Reconciliation entry
  = -- | There is no conflict, although there may be missing entries
    Coherent
      -- | Start appending from this index
      !LogIndex
      -- | Entries which aren't in the log yet
      !(Seq (Term, entry))
  | -- | There is a conflict that needs to be resolved
    Incoherent
      -- | Truncate from, and including, this index
      !LogIndex
      -- | Entries that aren't in the log yet
      !(Seq (Term, entry))

-- | Reconcile an existing 'Log' with new entries starting from a previous log index.
reconcile :: Log entry node -> LogIndex -> Seq (Term, entry) -> Reconciliation entry
reconcile log' prevIx = go (succ prevIx)
  where
    go !ix remaining = case Seq.viewl remaining of
      Seq.EmptyL -> Coherent ix Seq.empty
      (t, _) Seq.:< rest -> case log' !? ix of
        LogIndexInSnapshot _ -> go (succ ix) rest
        Found (existingTerm, _, _)
          | existingTerm == t -> go (succ ix) rest
          | otherwise -> Incoherent ix remaining
        NotFound -> Coherent ix remaining

data Lookup a
  = LogIndexInSnapshot SnapshotMetadata
  | Found !a
  | NotFound
  deriving (Functor)

(!?) :: Log entry node -> LogIndex -> Lookup (Term, LogIndex, entry)
(!?) log'@(Log es meta@(SnapshotMetadata lst _) _ _) ix
  | ix <= lst = LogIndexInSnapshot meta
  | otherwise =
      maybe NotFound Found $
        -- Seq.!? is zero-based indexing, but the Raft log
        -- is traditionally one-based indexing, hence the -1 offset
        es Seq.!? (fromIntegral (relativeIndex log' ix) - 1)

logEntries :: Log entry node -> Seq (Term, LogIndex, entry)
logEntries = lEntries

newLog :: Log entry node
newLog = buildLog mempty Nothing

lastLogIndex :: Log entry node -> LogIndex
lastLogIndex = lLastIndex
{-# INLINE lastLogIndex #-}

lastLogInfo :: Log entry node -> (Term, LogIndex)
lastLogInfo (Log _ _ lix lt) = (lt, lix)
{-# INLINE lastLogInfo #-}

-- | Apply a snapshot to the log if it advances the log index only.
-- Otherwise, this function does nothing.
applySnapshot :: SnapshotMetadata -> Log entry node -> Log entry node
applySnapshot newSnapshot@((SnapshotMetadata absoluteLastIndex lastSnapshotTerm)) log'
  | absoluteLastIndex <= smLastIncludedIndex (lSnapshotMetadata log') = log'
  | otherwise = case log' !? absoluteLastIndex of
      Found (entryTerm, _, _)
        -- An invariant is that if the log's entry at the same tip index
        -- as the snapshot has the same term, then the rest of the log is also
        -- contained in the snapshot. We can truncate the log
        --
        -- Otherwise, the log must be entirely replaced by the snapshot
        | entryTerm == lastSnapshotTerm ->
            let relativeLastIndex = relativeIndex log' absoluteLastIndex
             in Log
                  (Seq.drop (fromIntegral relativeLastIndex) (lEntries log'))
                  newSnapshot
                  (lLastIndex log')
                  (lLastTerm log')
      _ ->
        Log
          { lEntries = mempty,
            lSnapshotMetadata = newSnapshot,
            lLastIndex = absoluteLastIndex,
            lLastTerm = lastSnapshotTerm
          }
