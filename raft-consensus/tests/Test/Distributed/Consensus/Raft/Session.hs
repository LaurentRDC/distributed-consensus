{-# LANGUAGE ExplicitForAll #-}
{-# LANGUAGE NoScopedTypeVariables #-}

module Test.Distributed.Consensus.Raft.Session (tests) where

import Control.Concurrent.Class.MonadSTM (atomically, newTQueueIO, readTQueue, writeTQueue)
import Control.Monad (replicateM, void)
import Control.Monad.IOSim (runSimOrThrow)
import Data.Maybe (fromMaybe)
import qualified Data.Set as Set
import Data.Traversable (for)
import Distributed.Consensus.Raft (ClusterConfiguration (Simple))
import Distributed.Consensus.Raft.Admin (AdminImplementation (..), withAdminSession)
import qualified Distributed.Consensus.Raft.Admin as Admin
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    Request (..),
    Response (..),
    lowestUnacknowledgedSequenceNum,
    newRequest,
    sendClientRequest,
    sessionId,
    withClientSession,
  )
import qualified Distributed.Consensus.Raft.Client as Client
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck
  ( Property,
    chooseInt,
    counterexample,
    forAll,
    shuffle,
    testProperty,
    (===),
  )

tests :: TestTree
tests =
  testGroup
    "Session handling"
    [ testProperty "Oldest client outstanding request sequence number is valid" testPropClientOutstanding,
      testProperty "Oldest admin outstanding request sequence number is valid" testPropAdminOutstanding
    ]

testPropClientOutstanding :: Property
testPropClientOutstanding =
  forAll (chooseInt (1, 20) >>= \n -> shuffle [0 .. n - 1]) $ \order ->
    let n = length order

        expected :: [Int]
        expected =
          [ lowest (Set.fromList [0 .. n - 1] `Set.difference` Set.fromList answered)
          | answered <- inits' order
          ]
          where
            lowest remaining = fromMaybe n (Set.lookupMin remaining)
            inits' xs =
              [ take k xs
              | k <- [0 .. length xs]
              ]

        observed :: [Int]
        observed = fmap fromIntegral $ runSimOrThrow $ do
          inbox <- newTQueueIO
          let impl =
                ClientImplementation
                  { sendRequest = \leader (MkRequest reqId _ _) ->
                      atomically $
                        writeTQueue inbox (MkResponse reqId (Just leader) (Client.Success ())),
                    receiveResponse = atomically (readTQueue inbox),
                    Client.generateSessionId = \_ -> pure (sessionId 0 0)
                  }
          withClientSession (0 :: Int) impl $ \session -> do
            requests <- replicateM n (newRequest session ())
            before <- atomically $ lowestUnacknowledgedSequenceNum session
            afterEach <- for order $ \ix -> do
              void $
                sendClientRequest
                  session
                  maxBound
                  0
                  (requests !! ix)
              atomically $ lowestUnacknowledgedSequenceNum session
            pure (before : afterEach)
     in counterexample ("Response order: " <> show order) (observed === expected)

testPropAdminOutstanding :: Property
testPropAdminOutstanding =
  forAll (chooseInt (1, 20) >>= \n -> shuffle [0 .. n - 1]) $ \order ->
    let n = length order

        expected :: [Int]
        expected =
          [ lowest (Set.fromList [0 .. n - 1] `Set.difference` Set.fromList answered)
          | answered <- inits' order
          ]
          where
            lowest remaining = fromMaybe n (Set.lookupMin remaining)
            inits' xs =
              [ take k xs
              | k <- [0 .. length xs]
              ]

        observed :: [Int]
        observed = fmap fromIntegral $ runSimOrThrow $ do
          inbox <- newTQueueIO
          let impl =
                AdminImplementation
                  { sendAdminRequest = \leader (MkRequest reqId _ _) ->
                      atomically $
                        writeTQueue inbox (MkResponse reqId (Just leader) (Admin.ClusterConfigurationIs (Simple mempty))),
                    receiveAdminResponse = atomically (readTQueue inbox),
                    Admin.generateSessionId = \_ -> pure (sessionId 0 0)
                  }
          withAdminSession (0 :: Int) impl $ \session -> do
            requests <- replicateM n (Admin.getClusterConfiguration session)
            before <- atomically $ Admin.lowestUnacknowledgedSequenceNum session
            afterEach <- for order $ \ix -> do
              void $
                Admin.sendAdminCommand
                  session
                  maxBound
                  0
                  (requests !! ix)
              atomically $ Admin.lowestUnacknowledgedSequenceNum session
            pure (before : afterEach)
     in counterexample ("Response order: " <> show order) (observed === expected)
