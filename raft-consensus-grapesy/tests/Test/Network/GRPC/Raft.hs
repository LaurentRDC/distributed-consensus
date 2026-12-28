{-# LANGUAGE UndecidableInstances #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module Test.Network.GRPC.Raft (tests) where

import Codec.Serialise (Serialise, deserialiseOrFail, serialise)
import Control.Monad (replicateM)
import Data.Bifunctor (first)
import Data.ByteString qualified as BS
import Data.ByteString.Lazy qualified as Lazy
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Set qualified as Set
import Data.Void (Void, absurd)
import Distributed.Consensus.Raft
  ( AdminCommand (..),
    AdminCommandResult (..),
    ClusterConfiguration (..),
    ClusterState (..),
    Config (..),
    Implementation (..),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    Networking (..),
    RPC (..),
    RPCResult (..),
    RequestVote (..),
    Snapshot (..),
    SnapshotMetadata (..),
    StateMachineStep (..),
    ephemeralPersistence,
    nullTracer,
    simpleConfig,
    withRaftServer,
  )
import Distributed.Consensus.Raft.Serialise.Instances ()
import Network.GRPC.Raft
  ( Node (..),
    Protobuf (..),
    TLSConfig (..),
    withNetworking,
  )
import Network.GRPC.Raft.Admin qualified as Admin
import Network.GRPC.Raft.Client qualified as Client
import Network.Socket
  ( Family (AF_INET),
    SockAddr (SockAddrInet),
    SocketType (Stream),
    bind,
    close,
    defaultProtocol,
    getSocketName,
    socket,
    tupleToHostAddress,
  )
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertFailure, testCase, (@?=))

tests :: TestTree
tests =
  testGroup
    "Network.GRPC.Raft"
    [ clusterMessages,
      clientResponses,
      adminResponses
    ]

tls :: TLSConfig
tls =
  TLSConfig
    { tcCertificate = "tests/certificates/test-certificate-unsafe.pem",
      tcPrivateKey = "tests/certificates/test-private-key-unsafe.pem",
      tcTrusted = "tests/certificates/test-certificate-unsafe.pem"
    }

freeNode :: IO Node
freeNode = do
  sock <- socket AF_INET Stream defaultProtocol
  bind sock (SockAddrInet 0 (tupleToHostAddress (127, 0, 0, 1)))
  SockAddrInet port _ <- getSocketName sock
  close sock
  pure Node {nHost = "127.0.0.1", nPort = fromIntegral port}

clusterMessages :: TestTree
clusterMessages =
  testCase "RPCs, RPC results and snapshots are delivered" $ do
    a <- freeNode
    b <- freeNode
    let snapshot =
          IS
            InstallSnapshot
              { isLeaderTerm = 2,
                isLeaderNode = a,
                isSnapshot =
                  Snapshot
                    { sMetadata =
                        SnapshotMetadata
                          { smLastIncludedIndex = 10,
                            smLastIncludedTerm = 2
                          },
                      sData = BS.replicate (5 * 1024 * 1024) 7,
                      sSessionCache = mempty,
                      sCluster = Simple mempty
                    }
              }
        vote =
          RV
            RequestVote
              { rvCandidateTerm = 2,
                rvCandidateNode = a,
                rvCandidateLastLogEntryIndex = 10,
                rvCandidateLastLogEntryTerm = 2,
                rvPreVote = False
              }
        result =
          ISR
            InstallSnapshotResult
              { isrTerm = 2,
                isrNode = b,
                isrSnapshotMetadata =
                  SnapshotMetadata
                    { smLastIncludedIndex = 10,
                      smLastIncludedTerm = 2
                    }
              }
    timeout
      2_000_000
      ( withNetworking @() @() @BS.ByteString @Void tls a $ \na ->
          withNetworking @() @() @BS.ByteString @Void tls b $ \nb -> do
            sendRPC na b snapshot
            sendRPC na b vote
            received <- replicateM 2 (receiveRPC nb)
            -- Snapshots travel separately from other RPCs, so the order is not guaranteed
            Set.fromList received @?= Set.fromList [snapshot, vote]
            sendRPCResult nb a result
            receiveRPCResult na >>= (@?= result)
      )
      >>= maybe
        (assertFailure "timeout")
        pure

clientResponses :: TestTree
clientResponses =
  testCase "a client gets responses from a cluster" $ do
    withCluster $ \nodes -> Client.withSession @Int @Void @Int (tcTrusted tls) nodes $ \session -> do
      results <- mapM (\n -> Client.withRequest session n (`Client.sendRequest` 30_000_000)) [1, 2]
      results @?= [Right 1, Right 3]

adminResponses :: TestTree
adminResponses =
  testCase "an admin gets responses from a cluster" $ do
    withCluster $ \nodes -> Admin.withSession (tcTrusted tls) nodes $ \session -> do
      result <- Admin.withRequest session GetClusterConfiguration (\req -> Admin.sendRequest req 30_000_000 Nothing)
      result @?= Right (ClusterConfigurationIs (Simple (Set.fromList (toList nodes))))

withCluster :: (NonEmpty Node -> IO a) -> IO a
withCluster k = do
  n1 <- freeNode
  n2 <- freeNode
  n3 <- freeNode
  let nodes = [n1, n2, n3]
      server node continue = withNetworking tls node $ \network -> do
        config <- simpleConfig node
        withRaftServer
          config {electionTimeoutRange = (150_000, 300_000), heartBeatTimeout = 50_000}
          (InCluster (Set.delete node (Set.fromList nodes)))
          (0 :: Int)
          Implementation
            { persistence = ephemeralPersistence,
              stateMachine = \n -> Transition (\s -> (s + n, s + n)),
              stateMonitor = absurd,
              networking = network,
              tracer = nullTracer
            }
          continue
  timeout 2_000_000 (foldr server (k (n1 :| [n2, n3])) nodes)
    >>= maybe (assertFailure "timeout") pure

instance (Serialise msg) => Protobuf msg where
  encodeProtobuf = Lazy.toStrict . serialise
  decodeProtobuf = first show . deserialiseOrFail . Lazy.fromStrict

instance Serialise Node
