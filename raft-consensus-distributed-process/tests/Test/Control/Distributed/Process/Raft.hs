{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module Test.Control.Distributed.Process.Raft (tests) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (withAsync)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Distributed.Process (NodeId (NodeId), Process, link, spawnLocal)
import Control.Distributed.Process.Node (LocalNode (localNodeId), initRemoteTable, newLocalNode, runProcess)
import Control.Distributed.Process.Raft (networking)
import qualified Control.Distributed.Process.Raft.Admin as Admin
import Control.Distributed.Process.Raft.Client (ClientSession)
import qualified Control.Distributed.Process.Raft.Client as Client
import Control.Monad (replicateM, replicateM_, unless, void)
import Control.Monad.IO.Class (liftIO)
import qualified Data.ByteString as BS
import Data.Either (isRight)
import Data.Foldable (for_)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Void (Void)
import Distributed.Consensus.Raft
  ( ClusterConfiguration (Simple),
    ClusterView (ClusterView),
    InstallSnapshot (..),
    InstallSnapshotResult (..),
    Networking (..),
    RPC (..),
    RPCResult (..),
    Request (..),
    RequestPayload (..),
    RequestVote (..),
    Response (..),
    ResponsePayload (..),
    SessionId (..),
    Snapshot (..),
    SnapshotMetadata (..),
    requestPayload,
  )
import Distributed.Consensus.Raft.Admin
  ( AdminCommand (..),
    AdminCommandResult (..),
  )
import Network.Transport (EndPointAddress (EndPointAddress), Transport)
import qualified Network.Transport.InMemory as InMemory
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup, withResource)
import Test.Tasty.HUnit (assertFailure, testCase, (@?=))

tests :: TestTree
tests = withResource InMemory.createTransport (\_ -> pure ()) $
  \getTransport ->
    testGroup
      "Control.Distributed.Process.Raft"
      [ testAdminCommands getTransport,
        testClientCommands getTransport,
        testClientResponsesInBursts getTransport,
        testSnapshotNotResentWhileInFlight getTransport
      ]

testAdminCommands :: IO Transport -> TestTree
testAdminCommands getTransport = testCase "Tests that admin commands are communicated" $ do
  t <- getTransport
  node <- newLocalNode t initRemoteTable
  ready <- newEmptyMVar
  let serverNodeId = localNodeId node
  withAsync (sendAdminCommands ready t serverNodeId) $ \_ -> runProcess node $ do
    serverNetwork <- networking @() @Void @() @()
    liftIO $ putMVar ready ()
    let expectations =
          [ (RequestPayload $ JoinCluster arbitraryOtherNodeId, ResponsePayload JoinInitiated),
            (RequestPayload LeaveCluster, ResponsePayload LeaveInitiated),
            (RequestPayload GetClusterConfiguration, ResponsePayload ShutdownInitiated), -- mismatch
            (RequestPayload ShutDown, ResponsePayload ShutdownInitiated)
          ]

    -- First message in the mailbox will always be session registration
    -- We need to reply immediately to it so that the Admin session is assigned
    Request reqId originator _ (RegisterSession _) <- receiveAdminRequest serverNetwork
    sendAdminResponse
      serverNetwork
      originator
      ( Response
          reqId
          (Just serverNodeId)
          ( SessionRegistered
              (SessionId 0 0)
              (ClusterView 0 (Simple mempty))
          )
      )

    for_ expectations $ \(expectation, response) -> do
      req <- receiveAdminRequest serverNetwork
      liftIO (requestPayload req @?= expectation)
      sendAdminResponse
        serverNetwork
        (requestOriginator req)
        ( Response
            { responseRequestId = requestId req,
              responseClusterLeader = Nothing,
              responsePayload = response
            }
        )
  where
    arbitraryOtherNodeId :: NodeId
    arbitraryOtherNodeId = NodeId $ EndPointAddress "some-arbitrary-node-id"

    sendAdminCommands ready transport serverNodeId = do
      _ <- liftIO $ takeMVar ready
      node <- newLocalNode transport initRemoteTable
      runProcess node $ Admin.withSession (serverNodeId :| []) $ \session -> do
        for_ [Admin.JoinCluster arbitraryOtherNodeId, Admin.LeaveCluster, Admin.GetClusterConfiguration, Admin.ShutDown] $ \command ->
          void $ Admin.withRequest session command $ \req -> Admin.sendRequest req maxBound (Just serverNodeId)

testClientCommands :: IO Transport -> TestTree
testClientCommands getTransport = testCase "Tests that client commands are communicated" $ do
  t <- getTransport
  node <- newLocalNode t initRemoteTable
  ready <- newEmptyMVar
  let serverNodeId = localNodeId node

  timeout
    1_000_000
    ( withAsync (sendClientCommands ready t serverNodeId) $ \_ -> runProcess node $ do
        serverNetwork <- networking @() @Void @() @()
        liftIO $ putMVar ready ()

        -- First message in the mailbox will always be session registration
        -- We need to reply immediately to it so that the Client session is assigned
        Request reqId originator _ (RegisterSession _) :| _ <- receiveClientRequests serverNetwork
        sendClientResponse
          serverNetwork
          originator
          ( Response
              reqId
              (Just serverNodeId)
              ( SessionRegistered
                  (SessionId 0 0)
                  (ClusterView 0 (Simple mempty))
              )
          )

        let waitForAllRequests n = do
              if n == nRequests
                then pure ()
                else do
                  liftIO $ threadDelay 10_000
                  reqs <- receiveClientRequests serverNetwork
                  waitForAllRequests (n + length reqs)

        -- The test waits for all requests to have arrived.
        -- If they don't, the test will timeout, counting as a failure
        waitForAllRequests 0
    )
    >>= \case
      Just _ -> pure ()
      Nothing -> liftIO $ assertFailure "Server did not receive expected number of requests"
  where
    nRequests = 3
    sendClientCommands ready transport serverNodeId = do
      _ <- liftIO $ takeMVar ready
      node <- newLocalNode transport initRemoteTable
      runProcess node $ Client.withSession (serverNodeId :| []) $ \(session :: ClientSession () Void NodeId () Process) -> do
        -- To demonstrate that pipelining works, we send multiple requests from separate clients
        replicateM_ nRequests $
          spawnLocal
            ( -- We're re-using the 'request' mechanism even though there's no
              -- logic in the server to process a request and send a response.
              --
              -- We basicaly yeet a message '()' in a separate process, which
              -- blocks for as much time as possible, and then await that all requests be done
              void (Client.withRequest session () (`Client.sendRequest` maxBound))
            )
            >>= link

testClientResponsesInBursts :: IO Transport -> TestTree
testClientResponsesInBursts getTransport = testCase "Tests that every response is delivered when responses are sent in bursts" $ do
  t <- getTransport
  node <- newLocalNode t initRemoteTable
  ready <- newEmptyMVar
  results <- newEmptyMVar
  let serverNodeId = localNodeId node

  timeout
    5_000_000
    ( withAsync (sendClientCommands ready results t serverNodeId) $ \_ -> do
        runProcess node $ do
          serverNetwork <- networking @() @Void @() @()
          liftIO $ putMVar ready ()

          Request reqId originator _ (RegisterSession _) :| _ <- receiveClientRequests serverNetwork
          sendClientResponse
            serverNetwork
            originator
            (Response reqId (Just serverNodeId) (SessionRegistered (SessionId 0 0) (ClusterView 0 (Simple mempty))))

          -- Respond to requests as soon as they arrive. The requests arrive together, so the
          -- responses are produced together as well.
          let respondToAll answered =
                unless (answered == nRequests) $ do
                  requests <- receiveClientRequests serverNetwork
                  for_ requests $ \(Request rid client _ _) ->
                    sendClientResponse serverNetwork client (Response rid (Just serverNodeId) (ResponsePayload ()))
                  respondToAll (answered + length requests)

          respondToAll 0

        takeMVar results
    )
    >>= \case
      Just answers -> length (filter isRight answers) @?= nRequests
      Nothing -> liftIO $ assertFailure "Not every request received a response"
  where
    nRequests = 100
    sendClientCommands ready results transport serverNodeId = do
      _ <- liftIO $ takeMVar ready
      node <- newLocalNode transport initRemoteTable
      runProcess node $ Client.withSession (serverNodeId :| []) $ \(session :: ClientSession () Void NodeId () Process) -> do
        answers <- replicateM nRequests $ do
          answer <- liftIO newEmptyMVar
          void $ spawnLocal (Client.withRequest session () (`Client.sendRequest` maxBound) >>= liftIO . putMVar answer)
          pure answer
        liftIO $ traverse takeMVar answers >>= putMVar results

testSnapshotNotResentWhileInFlight :: IO Transport -> TestTree
testSnapshotNotResentWhileInFlight getTransport = testCase "Test snapshot chunking" $ do
  t <- getTransport
  sender <- newLocalNode t initRemoteTable
  receiver <- newLocalNode t initRemoteTable
  ready <- newEmptyMVar
  firstTwo <- newEmptyMVar
  third <- newEmptyMVar
  let senderId = localNodeId sender
      receiverId = localNodeId receiver
      snapshotAt index =
        IS
          ( InstallSnapshot
              { isLeaderTerm = 2,
                isLeaderNode = senderId,
                isSnapshot =
                  Snapshot
                    { sMetadata =
                        SnapshotMetadata
                          { smLastIncludedIndex = index,
                            smLastIncludedTerm = 2
                          },
                      sData = BS.replicate (2 * 1024 * 1024 + 5) 7,
                      sSessionCache = mempty,
                      sCluster = Simple mempty
                    }
              }
          )
      heartbeat =
        RV $
          RequestVote
            { rvCandidateTerm = 2,
              rvCandidateNode = senderId,
              rvCandidateLastLogEntryIndex = 10,
              rvCandidateLastLogEntryTerm = 2,
              rvPreVote = False
            }

  timeout
    10_000_000
    ( withAsync
        ( runProcess receiver $ do
            network <- networking @() @Void @BS.ByteString @()
            liftIO $ putMVar ready ()
            replicateM 2 (receiveRPC network) >>= liftIO . putMVar firstTwo
            sendRPCResult
              network
              senderId
              ( ISR
                  ( InstallSnapshotResult
                      { isrTerm = 2,
                        isrNode = receiverId,
                        isrSnapshotMetadata =
                          SnapshotMetadata
                            { smLastIncludedIndex = 10,
                              smLastIncludedTerm = 2
                            }
                      }
                  )
              )
            receiveRPC network >>= liftIO . putMVar third
        )
        $ \_ -> do
          takeMVar ready
          runProcess sender $ do
            network <- networking @() @Void @BS.ByteString @()
            sendRPC network receiverId (snapshotAt 10)
            sendRPC network receiverId (snapshotAt 11)
            sendRPC network receiverId heartbeat
            _ <- receiveRPCResult network
            sendRPC network receiverId (snapshotAt 12)
          (,) <$> takeMVar firstTwo <*> takeMVar third
    )
    >>= \case
      Just (received, later) -> do
        received @?= [snapshotAt 10, heartbeat]
        later @?= snapshotAt 12
      Nothing -> assertFailure "Receiver did not get the expected RPCs"
