{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module Main (main) where

import Codec.Serialise (Serialise, deserialiseOrFail, serialise)
import Data.Bifunctor (first)
import Distributed.Consensus.Raft
import Distributed.Consensus.Raft.Serialise.Instances ()
import RoundTrip.Arbitrary ()
import Test.Tasty (TestTree, defaultMain, testGroup)
import Test.Tasty.QuickCheck (Arbitrary, testProperty, (===))

type N = Int

main :: IO ()
main =
  defaultMain $
    testGroup
      "Serialise round-trips"
      [ roundTrip @Term "Term",
        roundTrip @LogIndex "LogIndex",
        roundTrip @SequenceNum "SequenceNum",
        roundTrip @ReadOnlySequenceNum "ReadOnlySequenceNum",
        roundTrip @SessionId "SessionId",
        roundTrip @ClientRequestId "ClientRequestId",
        roundTrip @(ClientOperation Int Int) "ClientOperation",
        roundTrip @AdminRequestId "AdminRequestId",
        roundTrip @(RequestPayload Int) "RequestPayload",
        roundTrip @(ResponsePayload N Int) "ResponsePayload",
        roundTrip @(Request ClientRequestId N Int) "Request",
        roundTrip @(Response ClientRequestId N Int) "Response",
        roundTrip @(AdminCommand N) "AdminCommand",
        roundTrip @(AdminCommandResult N) "AdminCommandResult",
        roundTrip @(ClusterConfiguration N) "ClusterConfiguration",
        roundTrip @(ClusterView N) "ClusterView",
        roundTrip @(ClientSessionState N Int) "ClientSessionState",
        roundTrip @SnapshotMetadata "SnapshotMetadata",
        roundTrip @(Snapshot N Int Int) "Snapshot",
        roundTrip @(Command Int) "Command",
        roundTrip @(LogEntry Int N) "LogEntry",
        roundTrip @(AppendEntries Int N) "AppendEntries",
        roundTrip @(AppendEntriesResult N Int) "AppendEntriesResult",
        roundTrip @(InstallSnapshot N Int Int) "InstallSnapshot",
        roundTrip @(InstallSnapshotResult N) "InstallSnapshotResult",
        roundTrip @(ClusterMembershipRequest N) "ClusterMembershipRequest",
        roundTrip @(ClusterMembershipError N) "ClusterMembershipError",
        roundTrip @(ClusterMembershipResult N) "ClusterMembershipResult",
        roundTrip @(RequestVote N) "RequestVote",
        roundTrip @(RequestVoteResult N) "RequestVoteResult",
        roundTrip @(RPC Int N Int Int) "RPC",
        roundTrip @(RPCResult N Int) "RPCResult"
      ]

roundTrip :: forall a. (Arbitrary a, Eq a, Show a, Serialise a) => String -> TestTree
roundTrip name = testProperty name $ \(x :: a) ->
  first show (deserialiseOrFail (serialise x)) === Right x
