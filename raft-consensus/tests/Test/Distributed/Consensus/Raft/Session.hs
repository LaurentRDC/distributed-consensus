{-# LANGUAGE ExplicitForAll #-}
{-# LANGUAGE NoScopedTypeVariables #-}

module Test.Distributed.Consensus.Raft.Session (tests) where

import Control.Concurrent.Class.MonadSTM (atomically, newTQueueIO, readTQueue, writeTQueue)
import Control.Monad (void)
import Control.Monad.IOSim (runSimOrThrow)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Maybe (fromMaybe)
import qualified Data.Set as Set
import Data.Traversable (for)
import Distributed.Consensus.Raft (ClusterConfiguration (Simple), ClusterView (..), ResponsePayload (..))
import Distributed.Consensus.Raft.Admin (AdminImplementation (..), Nonce (Nonce), RequestPayload (..), SessionId (..))
import qualified Distributed.Consensus.Raft.Admin as Admin
import Distributed.Consensus.Raft.Client
  ( ClientImplementation (..),
    Request (..),
    Response (..),
    defaultRetryPolicy,
    lowestUnacknowledgedSequenceNum,
    sendClientRequest,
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
                  { sendClientRequest = \leader (Request reqId _ _ payload) ->
                      atomically $
                        writeTQueue inbox $
                          Response reqId (Just leader) $ case payload of
                            RegisterSession _ -> SessionRegistered (SessionId 0 0) (ClusterView 0 (Simple mempty))
                            _ -> ResponsePayload (),
                    receiveClientResponse = atomically (readTQueue inbox),
                    generateClientNonce = pure (Nonce 0 0),
                    clientRetryPolicy = defaultRetryPolicy,
                    clientHeartbeatInterval = Client.defaultHeartbeatInterval
                  }
          Client.withSession (0 :: Int) (0 :| []) impl $ \session -> do
            let withRequests m k
                  | m <= (0 :: Int) = k []
                  | otherwise = Client.withRequest session () $ \req ->
                      withRequests (m - 1) (\sends -> k (Client.sendRequest req maxBound : sends))

            withRequests n $ \sends -> do
              before <- atomically $ lowestUnacknowledgedSequenceNum session
              afterEach <- for order $ \ix -> do
                void (sends !! ix)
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
                  { sendAdminRequest = \leader (Request reqId _ _ payload) ->
                      atomically $
                        writeTQueue inbox $
                          Response reqId (Just leader) $ case payload of
                            RegisterSession _ -> SessionRegistered (SessionId 0 0) (ClusterView 0 (Simple mempty))
                            _ -> ResponsePayload $ Admin.ClusterConfigurationIs (Simple mempty),
                    receiveAdminResponse = atomically (readTQueue inbox),
                    generateAdminNonce = pure (Nonce 0 0),
                    adminRetryPolicy = Admin.defaultRetryPolicy
                  }
          Admin.withSession (0 :: Int) (0 :| []) impl $ \session -> do
            let withRequests m k
                  | m <= (0 :: Int) = k []
                  | otherwise = Admin.withRequest session Admin.GetClusterConfiguration $ \req ->
                      withRequests (m - 1) (\sends -> k (Admin.sendRequest req maxBound Nothing : sends))

            withRequests n $ \sends -> do
              before <- atomically $ Admin.lowestUnacknowledgedSequenceNum session
              afterEach <- for order $ \ix -> do
                void (sends !! ix)
                atomically $ Admin.lowestUnacknowledgedSequenceNum session
              pure (before : afterEach)
     in counterexample ("Response order: " <> show order) (observed === expected)
