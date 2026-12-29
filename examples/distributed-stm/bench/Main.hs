{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE RankNTypes #-}

{- HLINT ignore "Use head" -}

module Main where

import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (async, cancel, forConcurrently_, link, replicateConcurrently_)
import Control.Concurrent.MVar (MVar, newEmptyMVar, putMVar, readMVar, takeMVar)
import Control.Concurrent.STM (atomically, modifyTVar, newTVarIO)
import Control.Distributed.Process (NodeId (..), Process)
import Control.Distributed.Process.Node (closeLocalNode, initRemoteTable, newLocalNode, runProcess)
import Control.Distributed.STM (Atomically, DSTMOpts (..), DVar, modifyDVar, newDVar, readDVar, retry, withDSTMOpts, writeDVar)
import Control.Exception (throwIO)
import Control.Monad (forM, forM_, forever, replicateM, unless)
import Control.Monad.IO.Class (liftIO)
import Data.IntMap.Strict (IntMap)
import qualified Data.IntMap.Strict as IntMap
import Distributed.Consensus.Raft (Config (heartBeatTimeout, maxLogLength))
import GHC.Clock (getMonotonicTimeNSec)
import Network.Transport (Transport, closeTransport)
import Network.Transport.TCP (createTransport, defaultTCPAddr, defaultTCPParameters)
import Network.Transport.TCP.Internal (encodeEndPointAddress)
import System.Directory.OsPath (getTemporaryDirectory)
import System.OsPath ((</>))
import qualified System.OsPath as OsPath
import System.Random.Stateful (randomRIO)
import Test.Tasty (localOption, withResource)
import Test.Tasty.Bench (RelStDev (..), TimeMode (WallTime), bench, bgroup, defaultMain, nfIO)

main :: IO ()
main = do
  defaultMain
    [ localOption WallTime
        $
        -- Only interested in relative orders-of-magnitude
        localOption (RelStDev 0.1)
        $ bgroup
          -- This top-level group exists so that we only have to apply
          -- local options once
          "dstm benchmark suite"
          [ bgroup
              "stm"
              [ bench
                  ( mconcat
                      [ "STM baseline (",
                        show nt,
                        " thread(s), ",
                        show nl,
                        " transactions)"
                      ]
                  )
                  (nfIO (baselineSTM nt nl))
              | nt <- [5],
                nl <- [10, 100]
              ],
            withResource (startCluster 5) stopCluster $ \getNodes ->
              bgroup
                "dstm (5 nodes)"
                [ bench
                    (show nl <> " transactions")
                    $ nfIO
                    $ getNodes >>= \(_, ns) ->
                      forConcurrently_ ns $ \n -> start n (transfers nl) >> takeMVar (done n)
                | nl <- [10, 100]
                ],
            withResource (startCluster 5) stopCluster $ \getNodes ->
              bgroup
                "dstm retry (5 nodes)"
                [ bgroup
                    "100 transfers while other nodes are blocked"
                    [ withResource (getNodes >>= blockNodes nb . snd) id $ \_ ->
                        bench (show nb <> " blocked") $
                          nfIO $
                            getNodes >>= \(_, ns) -> start (ns !! 0) (transfers 100) >> takeMVar (done (ns !! 0))
                    | nb <- [0, 1, 4]
                    ],
                  bgroup
                    "token ring"
                    [bench "100 hand-offs" $ nfIO $ getNodes >>= tokenRing . snd]
                ]
          ]
    ]

data Node = Node
  {go :: MVar Job, done :: MVar (), stop :: IO ()}

newtype Job = Job (Atomically -> IntMap (DVar Int) -> Process ())

start :: Node -> Job -> IO ()
start = putMVar . go

transfers :: Int -> Job
transfers nl = Job $ \datomically accounts -> workloadDSTM datomically accounts nl

newSharedDVar :: Node -> Int -> IO (DVar Int)
newSharedDVar n x = do
  var <- newEmptyMVar
  start n $ Job $ \datomically _ -> datomically (newDVar x) >>= liftIO . putMVar var
  takeMVar (done n)
  takeMVar var

blockNodes :: Int -> [Node] -> IO (IO ())
blockNodes nb ns = do
  let first = ns !! 0
  flag <- newSharedDVar first 0
  let blocked = take nb (drop 1 ns)
  forM_ blocked $ \n ->
    start n $ Job $ \datomically _ -> datomically $ readDVar flag >>= \x -> unless (x == 1) retry
  -- Give the nodes time to block
  threadDelay 200_000
  pure $ do
    start first $ Job $ \datomically _ -> datomically $ writeDVar flag 1
    mapM_ (takeMVar . done) (first : blocked)

-- | Each node in turn increments a token, waiting in 'retry' for its turn.
tokenRing :: [Node] -> IO ()
tokenRing ns = do
  token <- newSharedDVar (ns !! 0) 0
  forM_ (zip [0 ..] ns) $ \(i, n) ->
    start n $ Job $ \datomically _ -> forM_ [0 .. 19] $ \lap -> datomically $ do
      x <- readDVar token
      unless (x == lap * length ns + i) retry
      writeDVar token (x + 1)
  mapM_ (takeMVar . done) ns

startCluster :: Int -> IO (Transport, [Node])
startCluster numNodes = do
  now <- getMonotonicTimeNSec
  tmpdir <- getTemporaryDirectory
  let waldir = tmpdir </> OsPath.unsafeEncodeUtf (show now) -- time injects randomness
  transport <- either throwIO pure =<< createTransport (defaultTCPAddr "127.0.0.1" "4100") defaultTCPParameters

  accountsVar <- newEmptyMVar
  let nodeId ix = NodeId (encodeEndPointAddress "127.0.0.1" "4100" (fromIntegral ix))

  nodes <- forM (zip (True : repeat False) [0 .. numNodes - 1]) $ \(lead, ix) -> do
    localNode <- newLocalNode transport initRemoteTable
    goVar <- newEmptyMVar
    doneVar <- newEmptyMVar
    tid <- async
      $ runProcess localNode
      $ withDSTMOpts
        ( DSTMOpts
            waldir
            (\conf -> conf {heartBeatTimeout = 100_000, maxLogLength = Nothing})
        )
        [nodeId j | j <- [0 .. numNodes - 1], j /= ix]
      $ \datomically -> do
        accounts <-
          if lead
            then do
              accs <- datomically $ IntMap.fromList . zip [0 ..] <$> replicateM 100 (newDVar (10 :: Int))
              accs <$ liftIO (putMVar accountsVar accs)
            else liftIO (readMVar accountsVar)

        liftIO (putMVar doneVar ())
        forever $ do
          Job job <- liftIO (takeMVar goVar)
          job datomically accounts
          liftIO (putMVar doneVar ())

    link tid

    pure $ Node goVar doneVar (cancel tid >> closeLocalNode localNode)

  mapM_ (takeMVar . done) nodes
  pure (transport, nodes)

stopCluster :: (Transport, [Node]) -> IO ()
stopCluster (transport, nodes) = mapM_ stop nodes >> closeTransport transport

baselineSTM :: Int -> Int -> IO ()
baselineSTM numThreads numLoops = do
  accountMap <- IntMap.fromList . zip [0 ..] <$> replicateM 100 (newTVarIO (10 :: Int))
  let mi = minimum $ IntMap.keys accountMap
      ma = maximum $ IntMap.keys accountMap

  let loop n
        | n <= 0 = pure ()
        | otherwise = do
            source <- randomRIO (mi, ma)
            dest <- randomRIO (mi, ma)
            atomically $ do
              let sourceVar = accountMap IntMap.! source
                  destVar = accountMap IntMap.! dest
              modifyTVar sourceVar (subtract 1)
              modifyTVar destVar (+ 1)

            loop (pred n)

  replicateConcurrently_ numThreads $ loop numLoops

workloadDSTM :: Atomically -> IntMap (DVar Int) -> Int -> Process ()
workloadDSTM datomically accountMap nLoops = do
  let mi = minimum $ IntMap.keys accountMap
      ma = maximum $ IntMap.keys accountMap

  let loop n
        | n <= 0 = pure ()
        | otherwise = do
            source <- randomRIO (mi, ma)
            dest <- randomRIO (mi, ma)
            datomically $ do
              let sourceVar = accountMap IntMap.! source
                  destVar = accountMap IntMap.! dest
              modifyDVar sourceVar (subtract 1)
              modifyDVar destVar (+ 1)

            loop (pred n)

  loop nLoops
