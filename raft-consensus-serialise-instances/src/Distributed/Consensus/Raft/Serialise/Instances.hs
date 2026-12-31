{-# LANGUAGE LambdaCase #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- |
-- Module:      $module
-- Copyright:   (c) Laurent P. René de Cotret
-- License:     BSD 3-Clause
--
-- 'Serialise' instances for the types of "Distributed.Consensus.Raft".
--
-- This module exports nothing but instances; import it with @import Distributed.Consensus.Raft.Serialise.Instances ()@.
--
-- Encodings are written by hand rather than derived through 'GHC.Generics.Generic',
-- so that they do not change when constructors or fields are reordered.
module Distributed.Consensus.Raft.Serialise.Instances () where

import Codec.Serialise (Serialise (..))
import Codec.Serialise.Decoding (Decoder, decodeListLen, decodeListLenOf, decodeWord, decodeWord64)
import Codec.Serialise.Encoding (Encoding, encodeListLen, encodeWord, encodeWord64)
import Distributed.Consensus.Raft
  ( AdminCommand (..),
    AdminCommandResult (..),
    AdminRequestId (..),
    AppendEntries (..),
    AppendEntriesResult (..),
    ClientOperation (..),
    ClientRequestId (..),
    ClientSessionState (..),
    ClusterConfiguration (..),
    ClusterMembershipError (..),
    ClusterMembershipRequest (..),
    ClusterMembershipResult (..),
    ClusterView (..),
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

instance Serialise Nonce where
  encode (Nonce hi lo) = fields [encodeWord64 hi, encodeWord64 lo]
  decode = decodeFields 2 (Nonce <$> decodeWord64 <*> decodeWord64)

instance Serialise ClientRequestId where
  encode (ClientRequestId s n) = variant 0 [encode s, encode n]
  encode (ClientRegistrationId (Nonce hi lo)) = variant 1 [encode hi, encode lo]
  decode = decodeVariant $ \case
    0 -> ClientRequestId <$> decode <*> decode
    1 -> ClientRegistrationId <$> (Nonce <$> decode <*> decode)
    t -> unknownTag t

instance (Serialise entry, Serialise monitor) => Serialise (ClientOperation entry monitor) where
  encode (Apply entry) = variant 0 [encode entry]
  encode (Notify monitor scannedUpTo) = variant 1 [encode monitor, encode scannedUpTo]
  encode (Watch monitor scannedUpTo) = variant 2 [encode monitor, encode scannedUpTo]
  decode = decodeVariant $ \case
    0 -> Apply <$> decode
    1 -> Notify <$> decode <*> decode
    2 -> Watch <$> decode <*> decode
    t -> unknownTag t

instance Serialise AdminRequestId where
  encode (AdminRequestId s n) = variant 0 [encode s, encode n]
  encode (AdminRegistrationId (Nonce hi lo)) = variant 1 [encode hi, encode lo]
  decode = decodeVariant $ \case
    0 -> AdminRequestId <$> decode <*> decode
    1 -> AdminRegistrationId <$> (Nonce <$> decode <*> decode)
    t -> unknownTag t

instance (Serialise p) => Serialise (RequestPayload p) where
  encode = \case
    Heartbeat -> variant 0 []
    RequestPayload p -> variant 1 [encode p]
    RegisterSession nonce -> variant 2 [encode nonce]
    CancelMonitor -> variant 3 []
  decode = decodeVariant $ \case
    0 -> pure Heartbeat
    1 -> RequestPayload <$> decode
    2 -> RegisterSession <$> decode
    3 -> pure CancelMonitor
    t -> unknownTag t

instance (Ord n, Serialise n, Serialise r) => Serialise (ResponsePayload n r) where
  encode = \case
    HeartbeatEcho cv upTo -> variant 0 [encode cv, encode upTo]
    NotLeader cv -> variant 1 [encode cv]
    SessionExpired -> variant 2 []
    ResponsePayload r -> variant 3 [encode r]
    SessionRegistered s cv -> variant 4 [encode s, encode cv]
    MonitorPending ix -> variant 5 [encode ix]
    MonitorHistoryLost -> variant 6 []
    StreamPayload previous ix r -> variant 7 [encode previous, encode ix, encode r]
  decode = decodeVariant $ \case
    0 -> HeartbeatEcho <$> decode <*> decode
    1 -> NotLeader <$> decode
    2 -> pure SessionExpired
    3 -> ResponsePayload <$> decode
    4 -> SessionRegistered <$> decode <*> decode
    5 -> MonitorPending <$> decode
    6 -> pure MonitorHistoryLost
    7 -> StreamPayload <$> decode <*> decode <*> decode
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

instance (Ord n, Serialise i, Serialise n, Serialise r) => Serialise (Response i n r) where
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

instance (Ord node, Serialise node) => Serialise (ClusterView node) where
  encode (ClusterView ix conf) = fields [encode ix, encode conf]
  decode = decodeFields 2 (ClusterView <$> decode <*> decode)

instance (Serialise node, Serialise result) => Serialise (ClientSessionState node result) where
  encode (ClientSessionState lowest cache clientNode) = fields [encode lowest, encode cache, encode clientNode]
  decode = decodeFields 3 (ClientSessionState <$> decode <*> decode <*> decode)

instance Serialise SnapshotMetadata where
  encode m = fields [encode (smLastIncludedIndex m), encode (smLastIncludedTerm m)]
  decode = decodeFields 2 (SnapshotMetadata <$> decode <*> decode)

instance (Ord node, Serialise node, Serialise result, Serialise state) => Serialise (Snapshot node result state) where
  encode (Snapshot meta dat sessions cluster) = fields [encode meta, encode dat, encode sessions, encode cluster]
  decode = decodeFields 4 (Snapshot <$> decode <*> decode <*> decode <*> decode)

instance (Serialise entry) => Serialise (Command entry) where
  encode (Command rid outstandingSeq e) = fields [encode rid, encode outstandingSeq, encode e]
  decode = decodeFields 3 (Command <$> decode <*> decode <*> decode)

instance (Ord node, Serialise node, Serialise entry) => Serialise (LogEntry entry node) where
  encode = \case
    LogEntryCommand c -> variant 0 [encode c]
    LogEntryLeaderChange -> variant 1 []
    LogEntryMembershipChange c -> variant 2 [encode c]
    LogEntrySessionRegistered reqId sessId clientNode -> variant 3 [encode reqId, encode sessId, encode clientNode]
    LogEntrySessionExpired sessId -> variant 4 [encode sessId]
  decode = decodeVariant $ \case
    0 -> LogEntryCommand <$> decode
    1 -> pure LogEntryLeaderChange
    2 -> LogEntryMembershipChange <$> decode
    3 -> LogEntrySessionRegistered <$> decode <*> decode <*> decode
    4 -> LogEntrySessionExpired <$> decode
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

instance (Ord node, Serialise node, Serialise result, Serialise state) => Serialise (InstallSnapshot node result state) where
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
        encode (rvCandidateLastLogEntryTerm m),
        encode (rvPreVote m)
      ]
  decode = decodeFields 5 (RequestVote <$> decode <*> decode <*> decode <*> decode <*> decode)

instance (Serialise node) => Serialise (RequestVoteResult node) where
  encode m = fields [encode (rvrVoterNode m), encode (rvrVoterTerm m), encode (rvrVoteGranted m), encode (rvrPreVote m)]
  decode = decodeFields 4 (RequestVoteResult <$> decode <*> decode <*> decode <*> decode)

instance (Ord node, Serialise node, Serialise entry, Serialise result, Serialise state) => Serialise (RPC entry node result state) where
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
