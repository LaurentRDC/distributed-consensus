{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Data.List.NonEmpty (NonEmpty, nonEmpty)
import Data.Map.Strict qualified as Map
import Data.Maybe (maybeToList)
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Void (Void)
import Distributed.Consensus.Raft
import Network.GRPC.Raft (Node (..), Protobuf (..))
import Sequencer
import Sequencer.Protobuf ()
import Test.Tasty (TestTree, defaultMain, testGroup)
import Test.Tasty.HUnit (assertBool, testCase, (@?=))

main :: IO ()
main =
  defaultMain $
    testGroup
      "Sequencer.Protobuf"
      [ roundTrips "RPC" rpcs,
        roundTrips "RPCResult" rpcResults,
        roundTrips "ClientRequest" clientRequests,
        roundTrips "ClientResponses" (map pure clientResponses <> maybeToList (nonEmpty clientResponses)),
        testCase "An empty batch of ClientResponses is rejected" $
          assertBool "decoded an empty batch" (either (const True) (const False) (decodeProtobuf mempty :: Either String (NonEmpty (ClientResponse Node SequenceCounter)))),
        roundTrips "AdminRequest" adminRequests,
        roundTrips "AdminResponse" adminResponses
      ]

roundTrips :: (Protobuf a, Eq a, Show a) => String -> [a] -> TestTree
roundTrips name = testCase name . mapM_ (\x -> decodeProtobuf (encodeProtobuf x) @?= Right x)

node1, node2 :: Node
node1 = Node "127.0.0.1" 4000
node2 = Node "node2.example.com" 65535

session :: SessionId
session = SessionId 1 maxBound

cluster :: ClusterConfiguration Node
cluster = Joint (Set.fromList [node1]) (Set.fromList [node1, node2])

view :: ClusterView Node
view = ClusterView 7 cluster

clientRequestId :: ClientRequestId
clientRequestId = ClientRequestId session 3

snapshot :: Snapshot Node SequenceCounter Sequences
snapshot =
  Snapshot
    { sMetadata = SnapshotMetadata 10 2,
      sData = Sequences (Map.fromList [(SequenceName "orders", SequenceCounter 42), (SequenceName "", SequenceCounter 0)]),
      sSessionCache = Map.singleton session (ClientSessionState 2 node2 (Map.fromList [(2, SequenceCounter 41), (3, SequenceCounter 42)])),
      sCluster = Simple (Set.fromList [node1, node2])
    }

rpcs :: [RPC Operation Node SequenceCounter Sequences]
rpcs =
  [ AE
      AppendEntries
        { aeLeaderTerm = 3,
          aeLeaderNode = node1,
          aePreviousLogIndex = 9,
          aePreviousLogTerm = 2,
          aeEntries =
            Seq.fromList
              [ (2, LogEntryCommand (Command clientRequestId 2 (Next (SequenceName "orders")))),
                (2, LogEntryCommand (Command clientRequestId 2 (Peek (SequenceName "orders")))),
                (3, LogEntryLeaderChange),
                (3, LogEntryMembershipChange cluster),
                (3, LogEntrySessionRegistered (ClientRegistrationId (Nonce 5 6)) session node2),
                (3, LogEntrySessionExpired session)
              ],
          aeCommitIndex = 8,
          aeReadOnlySeqNum = 1
        },
    IS InstallSnapshot {isLeaderTerm = 3, isLeaderNode = node1, isSnapshot = snapshot},
    CM (ClusterMembershipJoinRequest node2),
    CM (ClusterMembershipLeaveRequest node2),
    RV RequestVote {rvCandidateTerm = 4, rvCandidateNode = node2, rvCandidateLastLogEntryIndex = 10, rvCandidateLastLogEntryTerm = 3, rvPreVote = False}
  ]

rpcResults :: [RPCResult Node SequenceCounter]
rpcResults =
  [ AER AppendEntriesResult {aerCurrentTerm = 3, aerNode = node2, aerMatch = True, aerNewEntryLogIndex = 11, aerPrevLogIndex = 10, aerReadOnlySeqNum = 1},
    AER AppendEntriesResult {aerCurrentTerm = 3, aerNode = node2, aerMatch = False, aerNewEntryLogIndex = 0, aerPrevLogIndex = 0, aerReadOnlySeqNum = 0},
    ISR InstallSnapshotResult {isrTerm = 3, isrNode = node2, isrSnapshotMetadata = SnapshotMetadata 10 2},
    CMR (ClusterMembershipJoinResult (Right node1)),
    CMR (ClusterMembershipJoinResult (Left (ClusterMembershipNoKnownLeader node2))),
    CMR (ClusterMembershipLeaveResult (Left (OngoingClusterMembershipChange node2))),
    RVR RequestVoteResult {rvrVoterNode = node2, rvrVoterTerm = 4, rvrVoteGranted = True, rvrPreVote = False}
  ]

clientRequests :: [ClientRequest Operation Void Node]
clientRequests =
  [ Request (ClientRegistrationId (Nonce 5 6)) node1 0 (RegisterSession (Nonce 5 6)),
    Request clientRequestId node1 2 Heartbeat,
    Request clientRequestId node1 2 (RequestPayload (Apply (Next (SequenceName "orders"))))
  ]

clientResponses :: [ClientResponse Node SequenceCounter]
clientResponses =
  [ Response (ClientRegistrationId (Nonce 5 6)) Nothing (SessionRegistered session view),
    Response clientRequestId (Just node1) (HeartbeatEcho view mempty),
    Response clientRequestId (Just node1) (NotLeader view),
    Response clientRequestId Nothing SessionExpired,
    Response clientRequestId (Just node1) (ResponsePayload (SequenceCounter 0))
  ]

adminRequests :: [AdminRequest Node]
adminRequests =
  [ Request (AdminRegistrationId (Nonce 5 6)) node1 0 (RegisterSession (Nonce 5 6)),
    Request adminRequestId node1 2 Heartbeat
  ]
    <> [Request adminRequestId node1 2 (RequestPayload command) | command <- [JoinCluster node2, LeaveCluster, GetClusterConfiguration, ShutDown]]
  where
    adminRequestId = AdminRequestId session 3

adminResponses :: [AdminResponse Node]
adminResponses =
  [ Response (AdminRegistrationId (Nonce 5 6)) Nothing (SessionRegistered session view),
    Response adminRequestId (Just node1) (HeartbeatEcho view mempty),
    Response adminRequestId (Just node1) (NotLeader view),
    Response adminRequestId Nothing SessionExpired
  ]
    <> [Response adminRequestId (Just node1) (ResponsePayload result) | result <- [JoinInitiated, LeaveInitiated, ShutdownInitiated, ClusterConfigurationIs cluster]]
  where
    adminRequestId = AdminRequestId session 3
