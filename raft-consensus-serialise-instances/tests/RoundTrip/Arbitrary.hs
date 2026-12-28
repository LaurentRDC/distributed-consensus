{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE StandaloneDeriving #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module RoundTrip.Arbitrary () where

import Data.Proxy (Proxy (..))
import Data.Word (Word64)
import Distributed.Consensus.Raft
  ( AdminCommand (..),
    AdminCommandResult (..),
    AdminRequestId (..),
    AppendEntries (..),
    AppendEntriesResult (..),
    ClientOperation,
    ClientRequestId (..),
    ClientSessionState (..),
    ClusterConfiguration (..),
    ClusterMembershipError (..),
    ClusterMembershipRequest (..),
    ClusterMembershipResult (..),
    ClusterView,
    Command (..),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    LogEntry (..),
    LogIndex,
    Nonce (..),
    RPC (..),
    RPCResult (..),
    ReadOnlySequenceNum,
    Request (..),
    RequestPayload (..),
    RequestVote (..),
    RequestVoteResult (..),
    Response (..),
    ResponsePayload (..),
    SequenceNum,
    SessionId (..),
    Snapshot (..),
    SnapshotMetadata (..),
    Term,
  )
import GHC.Generics (Generic, K1 (..), M1 (..), Rep, U1 (..), to, (:*:) (..), (:+:) (..))
import Test.QuickCheck (Arbitrary (..), Gen, frequency)

word :: (Num a) => Gen a
word = fromIntegral <$> (arbitrary :: Gen Word64)

-- Why can't QuickCheck provide this already ?!
newtype GenericArbitrary a = GenericArbitrary a

instance (Generic a, GArbitrary (Rep a)) => Arbitrary (GenericArbitrary a) where
  arbitrary = GenericArbitrary . to <$> garbitrary

class GArbitrary f where
  garbitrary :: Gen (f p)
  constructors :: Proxy f -> Int

instance GArbitrary U1 where
  garbitrary = pure U1
  constructors _ = 1

instance (Arbitrary c) => GArbitrary (K1 i c) where
  garbitrary = K1 <$> arbitrary
  constructors _ = 1

instance (GArbitrary f) => GArbitrary (M1 i t f) where
  garbitrary = M1 <$> garbitrary
  constructors _ = constructors (Proxy @f)

instance (GArbitrary f, GArbitrary g) => GArbitrary (f :*: g) where
  garbitrary = (:*:) <$> garbitrary <*> garbitrary
  constructors _ = 1

instance (GArbitrary f, GArbitrary g) => GArbitrary (f :+: g) where
  garbitrary =
    frequency
      [ (constructors (Proxy @f), L1 <$> garbitrary),
        (constructors (Proxy @g), R1 <$> garbitrary)
      ]
  constructors _ = constructors (Proxy @f) + constructors (Proxy @g)

deriving via GenericArbitrary Term instance Arbitrary Term

deriving via GenericArbitrary LogIndex instance Arbitrary LogIndex

instance Arbitrary SequenceNum where
  arbitrary = word

instance Arbitrary ReadOnlySequenceNum where
  arbitrary = word

deriving via GenericArbitrary SessionId instance Arbitrary SessionId

deriving via GenericArbitrary Nonce instance Arbitrary Nonce

deriving via GenericArbitrary ClientRequestId instance Arbitrary ClientRequestId

deriving via GenericArbitrary (ClientOperation e m) instance (Arbitrary e, Arbitrary m) => Arbitrary (ClientOperation e m)

deriving via GenericArbitrary AdminRequestId instance Arbitrary AdminRequestId

deriving via GenericArbitrary (RequestPayload p) instance (Arbitrary p) => Arbitrary (RequestPayload p)

deriving via GenericArbitrary (ResponsePayload n r) instance (Ord n, Arbitrary n, Arbitrary r) => Arbitrary (ResponsePayload n r)

deriving via GenericArbitrary (Request i n p) instance (Arbitrary i, Arbitrary n, Arbitrary p) => Arbitrary (Request i n p)

deriving via GenericArbitrary (Response i n r) instance (Ord n, Arbitrary i, Arbitrary n, Arbitrary r) => Arbitrary (Response i n r)

deriving via GenericArbitrary (AdminCommand node) instance (Arbitrary node) => Arbitrary (AdminCommand node)

deriving via GenericArbitrary (AdminCommandResult node) instance (Ord node, Arbitrary node) => Arbitrary (AdminCommandResult node)

deriving via GenericArbitrary (ClusterConfiguration node) instance (Ord node, Arbitrary node) => Arbitrary (ClusterConfiguration node)

deriving via GenericArbitrary (ClusterView node) instance (Ord node, Arbitrary node) => Arbitrary (ClusterView node)

deriving via GenericArbitrary SnapshotMetadata instance Arbitrary SnapshotMetadata

deriving via GenericArbitrary (ClientSessionState node result) instance (Arbitrary node, Arbitrary result) => Arbitrary (ClientSessionState node result)

deriving via GenericArbitrary (Snapshot node result state) instance (Ord node, Arbitrary node, Arbitrary result, Arbitrary state) => Arbitrary (Snapshot node result state)

deriving via GenericArbitrary (Command entry) instance (Arbitrary entry) => Arbitrary (Command entry)

deriving via GenericArbitrary (LogEntry entry node) instance (Ord node, Arbitrary node, Arbitrary entry) => Arbitrary (LogEntry entry node)

deriving via GenericArbitrary (AppendEntries entry node) instance (Ord node, Arbitrary node, Arbitrary entry) => Arbitrary (AppendEntries entry node)

deriving via GenericArbitrary (AppendEntriesResult node result) instance (Arbitrary node) => Arbitrary (AppendEntriesResult node result)

deriving via GenericArbitrary (InstallSnapshot node result state) instance (Ord node, Arbitrary node, Arbitrary result, Arbitrary state) => Arbitrary (InstallSnapshot node result state)

deriving via GenericArbitrary (InstallSnapshotResult node) instance (Arbitrary node) => Arbitrary (InstallSnapshotResult node)

deriving via GenericArbitrary (ClusterMembershipRequest node) instance (Arbitrary node) => Arbitrary (ClusterMembershipRequest node)

deriving via GenericArbitrary (ClusterMembershipError node) instance (Arbitrary node) => Arbitrary (ClusterMembershipError node)

deriving via GenericArbitrary (ClusterMembershipResult node) instance (Arbitrary node) => Arbitrary (ClusterMembershipResult node)

deriving via GenericArbitrary (RequestVote node) instance (Arbitrary node) => Arbitrary (RequestVote node)

deriving via GenericArbitrary (RequestVoteResult node) instance (Arbitrary node) => Arbitrary (RequestVoteResult node)

deriving via GenericArbitrary (RPC entry node result state) instance (Ord node, Arbitrary node, Arbitrary entry, Arbitrary result, Arbitrary state) => Arbitrary (RPC entry node result state)

deriving via GenericArbitrary (RPCResult node result) instance (Arbitrary node) => Arbitrary (RPCResult node result)
