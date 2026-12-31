{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedLabels #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module Sequencer.Protobuf () where

import Control.Monad ((>=>))
import Data.Bits (toIntegralSized)
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty, nonEmpty)
import Data.Map.Strict qualified as Map
import Data.ProtoLens (decodeMessage, defMessage, encodeMessage)
import Data.ProtoLens.Labels ()
import Data.Sequence qualified as Seq
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text qualified as Text
import Data.Void
import Distributed.Consensus.Raft
import Lens.Micro ((&), (.~), (^.))
import Network.GRPC.Raft (Node (..), Protobuf (..))
import Proto.Sequencer qualified as P
import Sequencer

instance Protobuf (RPC Operation Node SequenceCounter Sequences) where
  encodeProtobuf = encodeMessage . rpcToProto
  decodeProtobuf = decodeMessage >=> rpcFromProto

instance Protobuf (RPCResult Node SequenceCounter) where
  encodeProtobuf = encodeMessage . rpcResultToProto
  decodeProtobuf = decodeMessage >=> rpcResultFromProto

instance Protobuf (ClientRequest Operation Void Node) where
  encodeProtobuf = encodeMessage . clientRequestToProto
  decodeProtobuf = decodeMessage >=> clientRequestFromProto

instance Protobuf (NonEmpty (ClientResponse Node SequenceCounter)) where
  encodeProtobuf = encodeMessage . clientResponsesToProto
  decodeProtobuf = decodeMessage >=> clientResponsesFromProto

instance Protobuf (AdminRequest Node) where
  encodeProtobuf = encodeMessage . adminRequestToProto
  decodeProtobuf = decodeMessage >=> adminRequestFromProto

instance Protobuf (AdminResponse Node) where
  encodeProtobuf = encodeMessage . adminResponseToProto
  decodeProtobuf = decodeMessage >=> adminResponseFromProto

field :: String -> (pb -> Either String hs) -> Maybe pb -> Either String hs
field name = maybe (Left ("missing " <> name))

unset :: String -> Either String a
unset name = Left ("no case of " <> name <> " is set")

nodeToProto :: Node -> P.Node
nodeToProto Node {nHost, nPort} = defMessage & #host .~ Text.pack nHost & #port .~ fromIntegral nPort

nodeFromProto :: P.Node -> Either String Node
nodeFromProto m = case toIntegralSized (m ^. #port) of
  Just nPort -> Right Node {nHost = Text.unpack (m ^. #host), nPort}
  Nothing -> Left "port out of range"

nodesToProto :: Set Node -> P.NodeSet
nodesToProto nodes = defMessage & #nodes .~ map nodeToProto (Set.toList nodes)

nodesFromProto :: P.NodeSet -> Either String (Set Node)
nodesFromProto m = Set.fromList <$> traverse nodeFromProto (m ^. #nodes)

sessionIdToProto :: SessionId -> P.Uint128
sessionIdToProto (SessionId hi lo) = defMessage & #hi .~ hi & #lo .~ lo

sessionIdFromProto :: P.Uint128 -> Either String SessionId
sessionIdFromProto m = Right (SessionId (m ^. #hi) (m ^. #lo))

nonceToProto :: Nonce -> P.Uint128
nonceToProto (Nonce hi lo) = defMessage & #hi .~ hi & #lo .~ lo

nonceFromProto :: P.Uint128 -> Either String Nonce
nonceFromProto m = Right (Nonce (m ^. #hi) (m ^. #lo))

sequencesToProto :: Sequences -> P.Sequences
sequencesToProto Sequences {counters} = defMessage & #counters .~ Map.mapKeysMonotonic sequenceName (sequenceCounter <$> counters)

sequencesFromProto :: P.Sequences -> Either String Sequences
sequencesFromProto m = Right Sequences {counters = Map.mapKeysMonotonic SequenceName (SequenceCounter <$> m ^. #counters)}

operationToProto :: Operation -> P.Operation
operationToProto = \case
  Next name -> defMessage & #next .~ sequenceName name
  Peek name -> defMessage & #peek .~ sequenceName name

operationFromProto :: P.Operation -> Either String Operation
operationFromProto m = case m ^. #maybe'kind of
  Just (P.Operation'Next name) -> Right (Next (SequenceName name))
  Just (P.Operation'Peek name) -> Right (Peek (SequenceName name))
  Nothing -> unset "Operation"

clusterConfigurationToProto :: ClusterConfiguration Node -> P.ClusterConfiguration
clusterConfigurationToProto = \case
  Simple nodes -> defMessage & #simple .~ nodesToProto nodes
  Joint first second -> defMessage & #joint .~ (defMessage & #first .~ nodesToProto first & #second .~ nodesToProto second)

clusterConfigurationFromProto :: P.ClusterConfiguration -> Either String (ClusterConfiguration Node)
clusterConfigurationFromProto m = case m ^. #maybe'kind of
  Just (P.ClusterConfiguration'Simple nodes) -> Simple <$> nodesFromProto nodes
  Just (P.ClusterConfiguration'Joint joint) ->
    Joint <$> field "first" nodesFromProto (joint ^. #maybe'first) <*> field "second" nodesFromProto (joint ^. #maybe'second)
  Nothing -> unset "ClusterConfiguration"

clusterViewToProto :: ClusterView Node -> P.ClusterView
clusterViewToProto (ClusterView logIndex configuration) =
  defMessage & #logIndex .~ fromIntegral logIndex & #configuration .~ clusterConfigurationToProto configuration

clusterViewFromProto :: P.ClusterView -> Either String (ClusterView Node)
clusterViewFromProto m =
  ClusterView (fromIntegral (m ^. #logIndex)) <$> field "configuration" clusterConfigurationFromProto (m ^. #maybe'configuration)

sessionRequestIdToProto :: SessionId -> SequenceNum -> P.RequestId
sessionRequestIdToProto session sequenceNum =
  defMessage & #session .~ (defMessage & #sessionId .~ sessionIdToProto session & #sequenceNum .~ fromIntegral sequenceNum)

registrationRequestIdToProto :: Nonce -> P.RequestId
registrationRequestIdToProto nonce = defMessage & #registration .~ nonceToProto nonce

requestIdFromProto :: (SessionId -> SequenceNum -> id) -> (Nonce -> id) -> P.RequestId -> Either String id
requestIdFromProto session registration m = case m ^. #maybe'kind of
  Just (P.RequestId'Session s) ->
    session <$> field "session_id" sessionIdFromProto (s ^. #maybe'sessionId) <*> pure (fromIntegral (s ^. #sequenceNum))
  Just (P.RequestId'Registration nonce) -> registration <$> nonceFromProto nonce
  Nothing -> unset "RequestId"

clientRequestIdToProto :: ClientRequestId -> P.RequestId
clientRequestIdToProto = \case
  ClientRequestId session sequenceNum -> sessionRequestIdToProto session sequenceNum
  ClientRegistrationId nonce -> registrationRequestIdToProto nonce

clientRequestIdFromProto :: P.RequestId -> Either String ClientRequestId
clientRequestIdFromProto = requestIdFromProto ClientRequestId ClientRegistrationId

adminRequestIdToProto :: AdminRequestId -> P.RequestId
adminRequestIdToProto = \case
  AdminRequestId session sequenceNum -> sessionRequestIdToProto session sequenceNum
  AdminRegistrationId nonce -> registrationRequestIdToProto nonce

adminRequestIdFromProto :: P.RequestId -> Either String AdminRequestId
adminRequestIdFromProto = requestIdFromProto AdminRequestId AdminRegistrationId

commandToProto :: Command Operation -> P.Command
commandToProto (Command rid lowestOutstanding operation) =
  defMessage
    & #requestId .~ clientRequestIdToProto rid
    & #lowestOutstanding .~ fromIntegral lowestOutstanding
    & #operation .~ operationToProto operation

commandFromProto :: P.Command -> Either String (Command Operation)
commandFromProto m =
  Command
    <$> field "request_id" clientRequestIdFromProto (m ^. #maybe'requestId)
    <*> pure (fromIntegral (m ^. #lowestOutstanding))
    <*> field "operation" operationFromProto (m ^. #maybe'operation)

logEntryToProto :: LogEntry Operation Node -> P.LogEntry
logEntryToProto = \case
  LogEntryCommand command -> defMessage & #command .~ commandToProto command
  LogEntryLeaderChange -> defMessage & #leaderChange .~ defMessage
  LogEntryMembershipChange configuration -> defMessage & #membershipChange .~ clusterConfigurationToProto configuration
  LogEntrySessionRegistered rid session clientNode ->
    defMessage
      & #sessionRegistration
        .~ ( defMessage
               & #requestId .~ clientRequestIdToProto rid
               & #sessionId .~ sessionIdToProto session
               & #clientNode .~ nodeToProto clientNode
           )
  LogEntrySessionExpired session -> defMessage & #sessionExpired .~ sessionIdToProto session

logEntryFromProto :: P.LogEntry -> Either String (LogEntry Operation Node)
logEntryFromProto m = case m ^. #maybe'kind of
  Just (P.LogEntry'Command command) -> LogEntryCommand <$> commandFromProto command
  Just (P.LogEntry'LeaderChange _) -> Right LogEntryLeaderChange
  Just (P.LogEntry'MembershipChange configuration) -> LogEntryMembershipChange <$> clusterConfigurationFromProto configuration
  Just (P.LogEntry'SessionRegistration r) ->
    LogEntrySessionRegistered
      <$> field "request_id" clientRequestIdFromProto (r ^. #maybe'requestId)
      <*> field "session_id" sessionIdFromProto (r ^. #maybe'sessionId)
      <*> field "client_node" nodeFromProto (r ^. #maybe'clientNode)
  Just (P.LogEntry'SessionExpired session) -> LogEntrySessionExpired <$> sessionIdFromProto session
  Nothing -> unset "LogEntry"

termEntryToProto :: (Term, LogEntry Operation Node) -> P.TermEntry
termEntryToProto (term, entry) = defMessage & #term .~ fromIntegral term & #entry .~ logEntryToProto entry

termEntryFromProto :: P.TermEntry -> Either String (Term, LogEntry Operation Node)
termEntryFromProto m = (,) (fromIntegral (m ^. #term)) <$> field "entry" logEntryFromProto (m ^. #maybe'entry)

snapshotMetadataToProto :: SnapshotMetadata -> P.SnapshotMetadata
snapshotMetadataToProto (SnapshotMetadata index term) =
  defMessage & #lastIncludedIndex .~ fromIntegral index & #lastIncludedTerm .~ fromIntegral term

snapshotMetadataFromProto :: P.SnapshotMetadata -> Either String SnapshotMetadata
snapshotMetadataFromProto m = Right (SnapshotMetadata (fromIntegral (m ^. #lastIncludedIndex)) (fromIntegral (m ^. #lastIncludedTerm)))

clientSessionToProto :: ClientSessionState Node SequenceCounter -> P.ClientSession
clientSessionToProto (ClientSessionState lowestOutstanding node responseCache) =
  defMessage
    & #lowestOutstanding .~ fromIntegral lowestOutstanding
    & #node .~ nodeToProto node
    & #responseCache .~ Map.mapKeys fromIntegral (sequenceCounter <$> responseCache)

clientSessionFromProto :: P.ClientSession -> Either String (ClientSessionState Node SequenceCounter)
clientSessionFromProto m =
  ClientSessionState (fromIntegral (m ^. #lowestOutstanding))
    <$> field "node" nodeFromProto (m ^. #maybe'node)
    <*> pure (SequenceCounter <$> Map.mapKeys fromIntegral (m ^. #responseCache))

snapshotToProto :: Snapshot Node SequenceCounter Sequences -> P.Snapshot
snapshotToProto (Snapshot metadata state sessionCache cluster) =
  defMessage
    & #metadata .~ snapshotMetadataToProto metadata
    & #state .~ sequencesToProto state
    & #sessionCache .~ [defMessage & #sessionId .~ sessionIdToProto session & #session .~ clientSessionToProto cached | (session, cached) <- Map.toList sessionCache]
    & #cluster .~ clusterConfigurationToProto cluster

snapshotFromProto :: P.Snapshot -> Either String (Snapshot Node SequenceCounter Sequences)
snapshotFromProto m =
  Snapshot
    <$> field "metadata" snapshotMetadataFromProto (m ^. #maybe'metadata)
    <*> field "state" sequencesFromProto (m ^. #maybe'state)
    <*> (Map.fromList <$> traverse cached (m ^. #sessionCache))
    <*> field "cluster" clusterConfigurationFromProto (m ^. #maybe'cluster)
  where
    cached e =
      (,) <$> field "session_id" sessionIdFromProto (e ^. #maybe'sessionId) <*> field "session" clientSessionFromProto (e ^. #maybe'session)

appendEntriesToProto :: AppendEntries Operation Node -> P.AppendEntries
appendEntriesToProto (AppendEntries leaderTerm leader previousLogIndex previousLogTerm entries commitIndex readOnlySeqNum) =
  defMessage
    & #leaderTerm .~ fromIntegral leaderTerm
    & #leader .~ nodeToProto leader
    & #previousLogIndex .~ fromIntegral previousLogIndex
    & #previousLogTerm .~ fromIntegral previousLogTerm
    & #entries .~ map termEntryToProto (toList entries)
    & #commitIndex .~ fromIntegral commitIndex
    & #readOnlySeqNum .~ fromIntegral readOnlySeqNum

appendEntriesFromProto :: P.AppendEntries -> Either String (AppendEntries Operation Node)
appendEntriesFromProto m =
  AppendEntries (fromIntegral (m ^. #leaderTerm))
    <$> field "leader" nodeFromProto (m ^. #maybe'leader)
    <*> pure (fromIntegral (m ^. #previousLogIndex))
    <*> pure (fromIntegral (m ^. #previousLogTerm))
    <*> (Seq.fromList <$> traverse termEntryFromProto (m ^. #entries))
    <*> pure (fromIntegral (m ^. #commitIndex))
    <*> pure (fromIntegral (m ^. #readOnlySeqNum))

appendEntriesResultToProto :: AppendEntriesResult Node SequenceCounter -> P.AppendEntriesResult
appendEntriesResultToProto (AppendEntriesResult currentTerm node match newEntryLogIndex previousLogIndex readOnlySeqNum) =
  defMessage
    & #currentTerm .~ fromIntegral currentTerm
    & #node .~ nodeToProto node
    & #match .~ match
    & #newEntryLogIndex .~ fromIntegral newEntryLogIndex
    & #previousLogIndex .~ fromIntegral previousLogIndex
    & #readOnlySeqNum .~ fromIntegral readOnlySeqNum

appendEntriesResultFromProto :: P.AppendEntriesResult -> Either String (AppendEntriesResult Node SequenceCounter)
appendEntriesResultFromProto m =
  AppendEntriesResult (fromIntegral (m ^. #currentTerm))
    <$> field "node" nodeFromProto (m ^. #maybe'node)
    <*> pure (m ^. #match)
    <*> pure (fromIntegral (m ^. #newEntryLogIndex))
    <*> pure (fromIntegral (m ^. #previousLogIndex))
    <*> pure (fromIntegral (m ^. #readOnlySeqNum))

installSnapshotToProto :: InstallSnapshot Node SequenceCounter Sequences -> P.InstallSnapshot
installSnapshotToProto (InstallSnapshot leaderTerm leader snapshot) =
  defMessage & #leaderTerm .~ fromIntegral leaderTerm & #leader .~ nodeToProto leader & #snapshot .~ snapshotToProto snapshot

installSnapshotFromProto :: P.InstallSnapshot -> Either String (InstallSnapshot Node SequenceCounter Sequences)
installSnapshotFromProto m =
  InstallSnapshot (fromIntegral (m ^. #leaderTerm))
    <$> field "leader" nodeFromProto (m ^. #maybe'leader)
    <*> field "snapshot" snapshotFromProto (m ^. #maybe'snapshot)

installSnapshotResultToProto :: InstallSnapshotResult Node -> P.InstallSnapshotResult
installSnapshotResultToProto (InstallSnapshotResult term node metadata) =
  defMessage & #term .~ fromIntegral term & #node .~ nodeToProto node & #snapshotMetadata .~ snapshotMetadataToProto metadata

installSnapshotResultFromProto :: P.InstallSnapshotResult -> Either String (InstallSnapshotResult Node)
installSnapshotResultFromProto m =
  InstallSnapshotResult (fromIntegral (m ^. #term))
    <$> field "node" nodeFromProto (m ^. #maybe'node)
    <*> field "snapshot_metadata" snapshotMetadataFromProto (m ^. #maybe'snapshotMetadata)

clusterMembershipRequestToProto :: ClusterMembershipRequest Node -> P.ClusterMembershipRequest
clusterMembershipRequestToProto = \case
  ClusterMembershipJoinRequest node -> defMessage & #join .~ nodeToProto node
  ClusterMembershipLeaveRequest node -> defMessage & #leave .~ nodeToProto node

clusterMembershipRequestFromProto :: P.ClusterMembershipRequest -> Either String (ClusterMembershipRequest Node)
clusterMembershipRequestFromProto m = case m ^. #maybe'kind of
  Just (P.ClusterMembershipRequest'Join node) -> ClusterMembershipJoinRequest <$> nodeFromProto node
  Just (P.ClusterMembershipRequest'Leave node) -> ClusterMembershipLeaveRequest <$> nodeFromProto node
  Nothing -> unset "ClusterMembershipRequest"

clusterMembershipErrorToProto :: ClusterMembershipError Node -> P.ClusterMembershipError
clusterMembershipErrorToProto = \case
  ClusterMembershipNoKnownLeader node -> defMessage & #noKnownLeader .~ nodeToProto node
  OngoingClusterMembershipChange node -> defMessage & #ongoingChange .~ nodeToProto node

clusterMembershipErrorFromProto :: P.ClusterMembershipError -> Either String (ClusterMembershipError Node)
clusterMembershipErrorFromProto m = case m ^. #maybe'kind of
  Just (P.ClusterMembershipError'NoKnownLeader node) -> ClusterMembershipNoKnownLeader <$> nodeFromProto node
  Just (P.ClusterMembershipError'OngoingChange node) -> OngoingClusterMembershipChange <$> nodeFromProto node
  Nothing -> unset "ClusterMembershipError"

membershipOutcomeToProto :: Either (ClusterMembershipError Node) Node -> P.MembershipOutcome
membershipOutcomeToProto = \case
  Left failure -> defMessage & #failure .~ clusterMembershipErrorToProto failure
  Right node -> defMessage & #node .~ nodeToProto node

membershipOutcomeFromProto :: P.MembershipOutcome -> Either String (Either (ClusterMembershipError Node) Node)
membershipOutcomeFromProto m = case m ^. #maybe'kind of
  Just (P.MembershipOutcome'Failure failure) -> Left <$> clusterMembershipErrorFromProto failure
  Just (P.MembershipOutcome'Node node) -> Right <$> nodeFromProto node
  Nothing -> unset "MembershipOutcome"

clusterMembershipResultToProto :: ClusterMembershipResult Node -> P.ClusterMembershipResult
clusterMembershipResultToProto = \case
  ClusterMembershipJoinResult outcome -> defMessage & #join .~ membershipOutcomeToProto outcome
  ClusterMembershipLeaveResult outcome -> defMessage & #leave .~ membershipOutcomeToProto outcome

clusterMembershipResultFromProto :: P.ClusterMembershipResult -> Either String (ClusterMembershipResult Node)
clusterMembershipResultFromProto m = case m ^. #maybe'kind of
  Just (P.ClusterMembershipResult'Join outcome) -> ClusterMembershipJoinResult <$> membershipOutcomeFromProto outcome
  Just (P.ClusterMembershipResult'Leave outcome) -> ClusterMembershipLeaveResult <$> membershipOutcomeFromProto outcome
  Nothing -> unset "ClusterMembershipResult"

requestVoteToProto :: RequestVote Node -> P.RequestVote
requestVoteToProto (RequestVote candidateTerm candidate lastLogIndex lastLogTerm preVote) =
  defMessage
    & #candidateTerm .~ fromIntegral candidateTerm
    & #candidate .~ nodeToProto candidate
    & #lastLogIndex .~ fromIntegral lastLogIndex
    & #lastLogTerm .~ fromIntegral lastLogTerm
    & #preVote .~ preVote

requestVoteFromProto :: P.RequestVote -> Either String (RequestVote Node)
requestVoteFromProto m =
  RequestVote (fromIntegral (m ^. #candidateTerm))
    <$> field "candidate" nodeFromProto (m ^. #maybe'candidate)
    <*> pure (fromIntegral (m ^. #lastLogIndex))
    <*> pure (fromIntegral (m ^. #lastLogTerm))
    <*> pure (m ^. #preVote)

requestVoteResultToProto :: RequestVoteResult Node -> P.RequestVoteResult
requestVoteResultToProto (RequestVoteResult voter voterTerm voteGranted preVote) =
  defMessage & #voter .~ nodeToProto voter & #voterTerm .~ fromIntegral voterTerm & #voteGranted .~ voteGranted & #preVote .~ preVote

requestVoteResultFromProto :: P.RequestVoteResult -> Either String (RequestVoteResult Node)
requestVoteResultFromProto m =
  RequestVoteResult
    <$> field "voter" nodeFromProto (m ^. #maybe'voter)
    <*> pure (fromIntegral (m ^. #voterTerm))
    <*> pure (m ^. #voteGranted)
    <*> pure (m ^. #preVote)

rpcToProto :: RPC Operation Node SequenceCounter Sequences -> P.RPC
rpcToProto = \case
  AE rpc -> defMessage & #appendEntries .~ appendEntriesToProto rpc
  IS rpc -> defMessage & #installSnapshot .~ installSnapshotToProto rpc
  CM rpc -> defMessage & #clusterMembership .~ clusterMembershipRequestToProto rpc
  RV rpc -> defMessage & #requestVote .~ requestVoteToProto rpc

rpcFromProto :: P.RPC -> Either String (RPC Operation Node SequenceCounter Sequences)
rpcFromProto m = case m ^. #maybe'kind of
  Just (P.RPC'AppendEntries rpc) -> AE <$> appendEntriesFromProto rpc
  Just (P.RPC'InstallSnapshot rpc) -> IS <$> installSnapshotFromProto rpc
  Just (P.RPC'ClusterMembership rpc) -> CM <$> clusterMembershipRequestFromProto rpc
  Just (P.RPC'RequestVote rpc) -> RV <$> requestVoteFromProto rpc
  Nothing -> unset "RPC"

rpcResultToProto :: RPCResult Node SequenceCounter -> P.RPCResult
rpcResultToProto = \case
  AER result -> defMessage & #appendEntries .~ appendEntriesResultToProto result
  ISR result -> defMessage & #installSnapshot .~ installSnapshotResultToProto result
  CMR result -> defMessage & #clusterMembership .~ clusterMembershipResultToProto result
  RVR result -> defMessage & #requestVote .~ requestVoteResultToProto result

rpcResultFromProto :: P.RPCResult -> Either String (RPCResult Node SequenceCounter)
rpcResultFromProto m = case m ^. #maybe'kind of
  Just (P.RPCResult'AppendEntries result) -> AER <$> appendEntriesResultFromProto result
  Just (P.RPCResult'InstallSnapshot result) -> ISR <$> installSnapshotResultFromProto result
  Just (P.RPCResult'ClusterMembership result) -> CMR <$> clusterMembershipResultFromProto result
  Just (P.RPCResult'RequestVote result) -> RVR <$> requestVoteResultFromProto result
  Nothing -> unset "RPCResult"

clientRequestToProto :: ClientRequest Operation Void Node -> P.ClientRequest
clientRequestToProto (Request rid originator oldestOutstanding payload) = case payload of
  RegisterSession nonce -> header & #registerSession .~ nonceToProto nonce
  Heartbeat -> header & #heartbeat .~ defMessage
  CancelMonitor -> error "unreachable: monitors are disabled"
  RequestPayload (Apply operation) -> header & #request .~ operationToProto operation
  -- Note that GHC will infer that reaching 'Notify' / 'Watch' is impossible since `monitor ~ Void`
  where
    header =
      defMessage
        & #requestId .~ clientRequestIdToProto rid
        & #originator .~ nodeToProto originator
        & #oldestOutstanding .~ fromIntegral oldestOutstanding

clientRequestFromProto :: P.ClientRequest -> Either String (ClientRequest Operation Void Node)
clientRequestFromProto m =
  Request
    <$> field "request_id" clientRequestIdFromProto (m ^. #maybe'requestId)
    <*> field "originator" nodeFromProto (m ^. #maybe'originator)
    <*> pure (fromIntegral (m ^. #oldestOutstanding))
    <*> case m ^. #maybe'payload of
      Just (P.ClientRequest'RegisterSession nonce) -> RegisterSession <$> nonceFromProto nonce
      Just (P.ClientRequest'Heartbeat _) -> Right Heartbeat
      Just (P.ClientRequest'Request operation) -> RequestPayload . Apply <$> operationFromProto operation
      Nothing -> unset "ClientRequest"

adminCommandToProto :: AdminCommand Node -> P.AdminCommand
adminCommandToProto = \case
  JoinCluster node -> defMessage & #joinCluster .~ nodeToProto node
  LeaveCluster -> defMessage & #leaveCluster .~ defMessage
  GetClusterConfiguration -> defMessage & #getClusterConfiguration .~ defMessage
  ShutDown -> defMessage & #shutDown .~ defMessage

adminCommandFromProto :: P.AdminCommand -> Either String (AdminCommand Node)
adminCommandFromProto m = case m ^. #maybe'kind of
  Just (P.AdminCommand'JoinCluster node) -> JoinCluster <$> nodeFromProto node
  Just (P.AdminCommand'LeaveCluster _) -> Right LeaveCluster
  Just (P.AdminCommand'GetClusterConfiguration _) -> Right GetClusterConfiguration
  Just (P.AdminCommand'ShutDown _) -> Right ShutDown
  Nothing -> unset "AdminCommand"

adminCommandResultToProto :: AdminCommandResult Node -> P.AdminCommandResult
adminCommandResultToProto = \case
  JoinInitiated -> defMessage & #joinInitiated .~ defMessage
  LeaveInitiated -> defMessage & #leaveInitiated .~ defMessage
  ShutdownInitiated -> defMessage & #shutdownInitiated .~ defMessage
  ClusterConfigurationIs configuration -> defMessage & #clusterConfiguration .~ clusterConfigurationToProto configuration

adminCommandResultFromProto :: P.AdminCommandResult -> Either String (AdminCommandResult Node)
adminCommandResultFromProto m = case m ^. #maybe'kind of
  Just (P.AdminCommandResult'JoinInitiated _) -> Right JoinInitiated
  Just (P.AdminCommandResult'LeaveInitiated _) -> Right LeaveInitiated
  Just (P.AdminCommandResult'ShutdownInitiated _) -> Right ShutdownInitiated
  Just (P.AdminCommandResult'ClusterConfiguration configuration) -> ClusterConfigurationIs <$> clusterConfigurationFromProto configuration
  Nothing -> unset "AdminCommandResult"

adminRequestToProto :: AdminRequest Node -> P.AdminRequest
adminRequestToProto (Request rid originator oldestOutstanding payload) = case payload of
  RegisterSession nonce -> header & #registerSession .~ nonceToProto nonce
  Heartbeat -> header & #heartbeat .~ defMessage
  CancelMonitor -> error "unreachable: monitors are disabled"
  RequestPayload command -> header & #request .~ adminCommandToProto command
  where
    header =
      defMessage
        & #requestId .~ adminRequestIdToProto rid
        & #originator .~ nodeToProto originator
        & #oldestOutstanding .~ fromIntegral oldestOutstanding

adminRequestFromProto :: P.AdminRequest -> Either String (AdminRequest Node)
adminRequestFromProto m =
  Request
    <$> field "request_id" adminRequestIdFromProto (m ^. #maybe'requestId)
    <*> field "originator" nodeFromProto (m ^. #maybe'originator)
    <*> pure (fromIntegral (m ^. #oldestOutstanding))
    <*> case m ^. #maybe'payload of
      Just (P.AdminRequest'RegisterSession nonce) -> RegisterSession <$> nonceFromProto nonce
      Just (P.AdminRequest'Heartbeat _) -> Right Heartbeat
      Just (P.AdminRequest'Request command) -> RequestPayload <$> adminCommandFromProto command
      Nothing -> unset "AdminRequest"

sessionRegisteredToProto :: SessionId -> ClusterView Node -> P.SessionRegistered
sessionRegisteredToProto session cluster =
  defMessage & #sessionId .~ sessionIdToProto session & #cluster .~ clusterViewToProto cluster

sessionRegisteredFromProto :: P.SessionRegistered -> Either String (ResponsePayload Node response)
sessionRegisteredFromProto r =
  SessionRegistered
    <$> field "session_id" sessionIdFromProto (r ^. #maybe'sessionId)
    <*> field "cluster" clusterViewFromProto (r ^. #maybe'cluster)

clientResponseToProto :: ClientResponse Node SequenceCounter -> P.ClientResponse
clientResponseToProto (Response rid leader payload) = case payload of
  SessionRegistered session cluster -> header & #sessionRegistered .~ sessionRegisteredToProto session cluster
  -- Monitors are disabled, so there is no monitor progress to encode
  HeartbeatEcho cluster _ -> header & #heartbeatEcho .~ clusterViewToProto cluster
  NotLeader cluster -> header & #notLeader .~ clusterViewToProto cluster
  SessionExpired -> header & #sessionExpired .~ defMessage
  ResponsePayload counter -> header & #result .~ sequenceCounter counter
  MonitorPending _ -> error "unreachable: monitors are disabled"
  MonitorHistoryLost -> error "unreachable: monitors are disabled"
  StreamPayload {} -> error "unreachable: monitors are disabled"
  where
    header = defMessage & #requestId .~ clientRequestIdToProto rid & #maybe'clusterLeader .~ (nodeToProto <$> leader)

clientResponsesToProto :: NonEmpty (ClientResponse Node SequenceCounter) -> P.ClientResponses
clientResponsesToProto responses = defMessage & #responses .~ map clientResponseToProto (toList responses)

clientResponsesFromProto :: P.ClientResponses -> Either String (NonEmpty (ClientResponse Node SequenceCounter))
clientResponsesFromProto m = traverse clientResponseFromProto (m ^. #responses) >>= maybe (Left "empty batch of ClientResponses") Right . nonEmpty

clientResponseFromProto :: P.ClientResponse -> Either String (ClientResponse Node SequenceCounter)
clientResponseFromProto m =
  Response
    <$> field "request_id" clientRequestIdFromProto (m ^. #maybe'requestId)
    <*> traverse nodeFromProto (m ^. #maybe'clusterLeader)
    <*> case m ^. #maybe'payload of
      Just (P.ClientResponse'SessionRegistered r) -> sessionRegisteredFromProto r
      Just (P.ClientResponse'HeartbeatEcho cluster) -> flip HeartbeatEcho mempty <$> clusterViewFromProto cluster
      Just (P.ClientResponse'NotLeader cluster) -> NotLeader <$> clusterViewFromProto cluster
      Just (P.ClientResponse'SessionExpired _) -> Right SessionExpired
      Just (P.ClientResponse'Result counter) -> Right (ResponsePayload (SequenceCounter counter))
      Nothing -> unset "ClientResponse"

adminResponseToProto :: AdminResponse Node -> P.AdminResponse
adminResponseToProto (Response rid leader payload) = case payload of
  SessionRegistered session cluster -> header & #sessionRegistered .~ sessionRegisteredToProto session cluster
  -- Monitors are disabled, so there is no monitor progress to encode
  HeartbeatEcho cluster _ -> header & #heartbeatEcho .~ clusterViewToProto cluster
  NotLeader cluster -> header & #notLeader .~ clusterViewToProto cluster
  SessionExpired -> header & #sessionExpired .~ defMessage
  ResponsePayload result -> header & #result .~ adminCommandResultToProto result
  MonitorPending _ -> error "unreachable: monitors are disabled"
  MonitorHistoryLost -> error "unreachable: monitors are disabled"
  StreamPayload {} -> error "unreachable: monitors are disabled"
  where
    header = defMessage & #requestId .~ adminRequestIdToProto rid & #maybe'clusterLeader .~ (nodeToProto <$> leader)

adminResponseFromProto :: P.AdminResponse -> Either String (AdminResponse Node)
adminResponseFromProto m =
  Response
    <$> field "request_id" adminRequestIdFromProto (m ^. #maybe'requestId)
    <*> traverse nodeFromProto (m ^. #maybe'clusterLeader)
    <*> case m ^. #maybe'payload of
      Just (P.AdminResponse'SessionRegistered r) -> sessionRegisteredFromProto r
      Just (P.AdminResponse'HeartbeatEcho cluster) -> flip HeartbeatEcho mempty <$> clusterViewFromProto cluster
      Just (P.AdminResponse'NotLeader cluster) -> NotLeader <$> clusterViewFromProto cluster
      Just (P.AdminResponse'SessionExpired _) -> Right SessionExpired
      Just (P.AdminResponse'Result result) -> ResponsePayload <$> adminCommandResultFromProto result
      Nothing -> unset "AdminResponse"
