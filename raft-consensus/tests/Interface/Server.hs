{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE LambdaCase #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- This module exists for a single purpose: to show that all of the
-- types required to write an 'Implementation' are exported by
-- "Distributed.Consensus.Raft".
--
-- To ensure this, we implement de/serialisation via the
-- @serialise@ package
module Interface.Server
  ( implementation,
    CounterOp (..),
    Node,
    Result,
  )
where

import Codec.Serialise (Serialise (..), deserialise, serialise)
import Codec.Serialise.Decoding (Decoder, decodeListLen, decodeListLenOf, decodeWord, decodeWord64)
import Codec.Serialise.Encoding (Encoding, encodeListLen, encodeWord, encodeWord64)
import qualified Data.ByteString.Lazy as BSL
import Data.Functor ((<&>))
import Distributed.Consensus.Raft
  ( AdminCommand (..),
    AdminCommandResult (..),
    AdminRequestId (..),
    AppendEntries (..),
    AppendEntriesResult (..),
    ClientRequestId (..),
    ClusterConfiguration (..),
    ClusterMembershipError (..),
    ClusterMembershipRequest (..),
    ClusterMembershipResult (..),
    Command (Command),
    Implementation (..),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    LogEntry (..),
    LogIndex,
    Networking (..),
    Persistence (..),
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
    StateMachineStep (..),
    Term,
    nullTracer,
  )
import GHC.Generics (Generic)

type State = Int

type Result = Int

type Node = Int

data CounterOp = ReadCounter | Increment | Decrement
  deriving (Generic)

instance Serialise CounterOp

implementation :: Implementation CounterOp Node Result State IO
implementation =
  Implementation
    { persistence =
        Persistence
          { readLogEntriesFrom = \_ _ -> BSL.getContents <&> deserialise,
            writeLogEntry = \_ -> BSL.putStr . serialise,
            truncateLogEntriesFrom = \_ _ -> pure (),
            readTerm = \_ -> BSL.getContents <&> deserialise,
            writeTerm = \_ -> BSL.putStr . serialise,
            readVotedFor = \_ _ -> BSL.getContents <&> deserialise,
            writeVotedFor = \_ _ _ -> pure (),
            readSnapshot = \_ -> BSL.getContents <&> deserialise,
            writeSnapshot = \_ -> BSL.putStr . serialise,
            readCommitIndex = \_ -> BSL.getContents <&> deserialise,
            writeCommitIndex = \_ _ -> pure ()
          },
      stateMachine = \case
        ReadCounter -> Read id
        Increment -> Transition $ \st -> (succ st, succ st)
        Decrement -> Transition $ \st -> (pred st, pred st),
      networking =
        Networking
          { sendRPC = \_ -> BSL.putStr . serialise,
            sendRPCResult = \_ -> BSL.putStr . serialise,
            sendClientResponse = \_ -> BSL.putStr . serialise,
            sendAdminResponse = \_ -> BSL.putStr . serialise,
            receiveRPC = BSL.getContents <&> deserialise,
            receiveRPCResult = BSL.getContents <&> deserialise,
            receiveClientRequests = BSL.getContents <&> deserialise,
            receiveAdminRequest = BSL.getContents <&> deserialise
          },
      tracer = nullTracer
    }

instance Serialise Term where
  encode = encodeIntegral
  decode = decodeIntegral

instance Serialise LogIndex where
  encode = encodeIntegral
  decode = decodeIntegral

instance Serialise SequenceNum where
  encode = encodeIntegral
  decode = decodeIntegral

instance Serialise ReadOnlySequenceNum where
  encode = encodeIntegral
  decode = decodeIntegral

instance Serialise SessionId where
  encode (SessionId hi lo) = fields [encodeWord64 hi, encodeWord64 lo]
  decode = decodeFields 2 (SessionId <$> decodeWord64 <*> decodeWord64)

instance Serialise ClientRequestId where
  encode (ClientRequestId s n) = fields [encode s, encode n]
  decode = decodeFields 2 (ClientRequestId <$> decode <*> decode)

instance Serialise AdminRequestId where
  encode (AdminRequestId s n) = fields [encode s, encode n]
  decode = decodeFields 2 (AdminRequestId <$> decode <*> decode)

instance (Serialise p) => Serialise (RequestPayload p) where
  encode = \case
    Heartbeat -> variant 0 []
    RequestPayload p -> variant 1 [encode p]
  decode = decodeVariant $ \case
    0 -> pure Heartbeat
    1 -> RequestPayload <$> decode
    t -> unknownTag t

instance (Serialise r) => Serialise (ResponsePayload r) where
  encode = \case
    HeartbeatEcho -> variant 0 []
    NotLeader -> variant 1 []
    ResponsePayload r -> variant 2 [encode r]
  decode = decodeVariant $ \case
    0 -> pure HeartbeatEcho
    1 -> pure NotLeader
    2 -> ResponsePayload <$> decode
    t -> unknownTag t

instance (Serialise i, Serialise n, Serialise p) => Serialise (Request i n p) where
  encode r =
    fields
      [ encode (requestId r),
        encode (requestOriginator r),
        encode (requestOldestOutstanding r),
        encode (requestPayload r)
      ]
  decode = decodeFields 4 (Request <$> decode <*> decode <*> decode <*> decode)

instance (Serialise i, Serialise n, Serialise r) => Serialise (Response i n r) where
  encode r =
    fields
      [ encode (responseRequestId r),
        encode (responseClusterLeader r),
        encode (responsePayload r)
      ]
  decode = decodeFields 3 (Response <$> decode <*> decode <*> decode)

instance (Serialise node) => Serialise (AdminCommand node) where
  encode = \case
    JoinCluster n -> variant 0 [encode n]
    LeaveCluster -> variant 1 []
    GetClusterConfiguration -> variant 2 []
    ShutDown -> variant 3 []
  decode = decodeVariant $ \case
    0 -> JoinCluster <$> decode
    1 -> pure LeaveCluster
    2 -> pure GetClusterConfiguration
    3 -> pure ShutDown
    t -> unknownTag t

instance (Ord node, Serialise node) => Serialise (AdminCommandResult node) where
  encode = \case
    JoinInitiated -> variant 0 []
    LeaveInitiated -> variant 1 []
    ShutdownInitiated -> variant 2 []
    ClusterConfigurationIs c -> variant 3 [encode c]
  decode = decodeVariant $ \case
    0 -> pure JoinInitiated
    1 -> pure LeaveInitiated
    2 -> pure ShutdownInitiated
    3 -> ClusterConfigurationIs <$> decode
    t -> unknownTag t

instance (Ord node, Serialise node) => Serialise (ClusterConfiguration node) where
  encode = \case
    Simple s -> variant 0 [encode s]
    Joint a b -> variant 1 [encode a, encode b]
  decode = decodeVariant $ \case
    0 -> Simple <$> decode
    1 -> Joint <$> decode <*> decode
    t -> unknownTag t

instance Serialise SnapshotMetadata where
  encode m = fields [encode (smLastIncludedIndex m), encode (smLastIncludedTerm m)]
  decode = decodeFields 2 (SnapshotMetadata <$> decode <*> decode)

instance (Ord node, Serialise node, Serialise state) => Serialise (Snapshot node state) where
  encode s = fields [encode (sMetadata s), encode (sData s), encode (sCluster s)]
  decode = decodeFields 3 (Snapshot <$> decode <*> decode <*> decode)

instance (Ord node, Serialise node, Serialise entry) => Serialise (LogEntry entry node) where
  encode = \case
    LogEntryCommand (Command rid e) -> variant 0 [encode rid, encode e]
    LogEntryLeaderChange -> variant 1 []
    LogEntryMembershipChange c -> variant 2 [encode c]
  decode = decodeVariant $ \case
    0 -> (\rid e -> LogEntryCommand (Command rid e)) <$> decode <*> decode
    1 -> pure LogEntryLeaderChange
    2 -> LogEntryMembershipChange <$> decode
    t -> unknownTag t

instance (Ord node, Serialise node, Serialise entry) => Serialise (AppendEntries entry node) where
  encode m =
    fields
      [ encode (aeLeaderTerm m),
        encode (aeLeaderNode m),
        encode (aePreviousLogIndex m),
        encode (aePreviousLogTerm m),
        encode (aeEntries m),
        encode (aeCommitIndex m),
        encode (aeReadOnlySeqNum m)
      ]
  decode =
    decodeFields 7 $
      AppendEntries <$> decode <*> decode <*> decode <*> decode <*> decode <*> decode <*> decode

instance (Serialise node) => Serialise (AppendEntriesResult node result) where
  encode m =
    fields
      [ encode (aerCurrentTerm m),
        encode (aerNode m),
        encode (aerMatch m),
        encode (aerNewEntryLogIndex m),
        encode (aerPrevLogIndex m),
        encode (aerReadOnlySeqNum m)
      ]
  decode =
    decodeFields 6 $
      AppendEntriesResult <$> decode <*> decode <*> decode <*> decode <*> decode <*> decode

instance (Ord node, Serialise node, Serialise state) => Serialise (InstallSnapshot node state) where
  encode m = fields [encode (isLeaderTerm m), encode (isLeaderNode m), encode (isSnapshot m)]
  decode = decodeFields 3 (InstallSnapshot <$> decode <*> decode <*> decode)

instance (Serialise node) => Serialise (InstallSnapshotResult node) where
  encode m = fields [encode (isrTerm m), encode (isrNode m), encode (isrSnapshotMetadata m)]
  decode = decodeFields 3 (InstallSnapshotResult <$> decode <*> decode <*> decode)

instance (Serialise node) => Serialise (ClusterMembershipRequest node) where
  encode = \case
    ClusterMembershipJoinRequest n -> variant 0 [encode n]
    ClusterMembershipLeaveRequest n -> variant 1 [encode n]
  decode = decodeVariant $ \case
    0 -> ClusterMembershipJoinRequest <$> decode
    1 -> ClusterMembershipLeaveRequest <$> decode
    t -> unknownTag t

instance (Serialise node) => Serialise (ClusterMembershipError node) where
  encode = \case
    ClusterMembershipNoKnownLeader n -> variant 0 [encode n]
    OngoingClusterMembershipChange n -> variant 1 [encode n]
  decode = decodeVariant $ \case
    0 -> ClusterMembershipNoKnownLeader <$> decode
    1 -> OngoingClusterMembershipChange <$> decode
    t -> unknownTag t

instance (Serialise node) => Serialise (ClusterMembershipResult node) where
  encode = \case
    ClusterMembershipJoinResult r -> variant 0 [encode r]
    ClusterMembershipLeaveResult r -> variant 1 [encode r]
  decode = decodeVariant $ \case
    0 -> ClusterMembershipJoinResult <$> decode
    1 -> ClusterMembershipLeaveResult <$> decode
    t -> unknownTag t

instance (Serialise node) => Serialise (RequestVote node) where
  encode m =
    fields
      [ encode (rvCandidateTerm m),
        encode (rvCandidateNode m),
        encode (rvCandidateLastLogEntryIndex m),
        encode (rvCandidateLastLogEntryTerm m)
      ]
  decode = decodeFields 4 (RequestVote <$> decode <*> decode <*> decode <*> decode)

instance (Serialise node) => Serialise (RequestVoteResult node) where
  encode m = fields [encode (rvrVoterNode m), encode (rvrVoterTerm m), encode (rvrVoteGranted m)]
  decode = decodeFields 3 (RequestVoteResult <$> decode <*> decode <*> decode)

instance (Ord node, Serialise node, Serialise entry, Serialise state) => Serialise (RPC entry node state) where
  encode = \case
    AE m -> variant 0 [encode m]
    IS m -> variant 1 [encode m]
    CM m -> variant 2 [encode m]
    RV m -> variant 3 [encode m]
  decode = decodeVariant $ \case
    0 -> AE <$> decode
    1 -> IS <$> decode
    2 -> CM <$> decode
    3 -> RV <$> decode
    t -> unknownTag t

instance (Serialise node) => Serialise (RPCResult node result) where
  encode = \case
    AER m -> variant 0 [encode m]
    ISR m -> variant 1 [encode m]
    CMR m -> variant 2 [encode m]
    RVR m -> variant 3 [encode m]
  decode = decodeVariant $ \case
    0 -> AER <$> decode
    1 -> ISR <$> decode
    2 -> CMR <$> decode
    3 -> RVR <$> decode
    t -> unknownTag t

fields :: [Encoding] -> Encoding
fields xs = encodeListLen (fromIntegral (length xs)) <> mconcat xs

decodeFields :: Int -> Decoder s a -> Decoder s a
decodeFields n d = decodeListLenOf n *> d

variant :: Word -> [Encoding] -> Encoding
variant tag xs = fields (encodeWord tag : xs)

decodeVariant :: (Word -> Decoder s a) -> Decoder s a
decodeVariant f = decodeListLen *> decodeWord >>= f

unknownTag :: Word -> Decoder s a
unknownTag tag = fail ("unknown tag " <> show tag)

encodeIntegral :: (Integral a) => a -> Encoding
encodeIntegral = encodeWord64 . fromIntegral

decodeIntegral :: (Integral a) => Decoder s a
decodeIntegral = fromIntegral <$> decodeWord64
