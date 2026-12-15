{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}

module Main (main) where

import Control.Concurrent.Async (forConcurrently_)
import qualified Data.ByteString.Char8 as BS8
import Harness
import Test.Tasty (TestTree, localOption, withResource)
import Test.Tasty.Bench (RelStDev (..), TimeMode (WallTime), bench, bgroup, defaultMain, nfIO)

main :: IO ()
main =
  defaultMain
    [ localOption WallTime $
        -- The default confidence interval of 5% is hard to achieve in
        -- CI, so I'm making it 10% so we don't get failues
        localOption (RelStDev 10) $
          bgroup
            "Benchmark"
            [ benchmarksByTechnology storage network
            | storage <- [EphemeralStorage, SimulatedDisk 1_000],
              network <- [Instant, SimulatedLatency 1_000]
            ]
    ]

totalCommands :: Int
totalCommands = 128

clientCounts :: [Int]
clientCounts = [1, 8, 32]

sustainedCommandsPerClient :: Int
sustainedCommandsPerClient = 20

sustainedClientCounts :: [Int]
sustainedClientCounts = [8, 64, 512]

data Workload
  = Reads
  | Writes
  deriving (Show)

runWorkload :: Cluster -> Workload -> Int -> Int -> IO ()
runWorkload cluster w nClients total =
  forConcurrently_ (zip [0 ..] (take nClients cluster.clients)) $ \(c, runCommand) ->
    mapM_ (runCommand . workloadCommand) [c, c + nClients .. total - 1]
  where
    workloadCommand ix =
      case w of
        Reads -> Get key
        Writes -> Put key (BS8.pack (show ix))
      where
        key = BS8.singleton (toEnum (fromEnum 'a' + ix `mod` 128))

benchmarksByTechnology :: Storage -> Network -> TestTree
benchmarksByTechnology storage network =
  bgroup
    (show storage <> ", " <> show network)
    [ bgroup
        "Unloaded latency (1 client)"
        [ benchCluster (show workload) 1 $ \cluster -> runWorkload cluster workload 1 1
        | workload <- [Reads, Writes]
        ],
      bgroup
        (show totalCommands <> " commands")
        [ bgroup
            (show workload)
            [ benchCluster (show nClients <> " clients") nClients $ \cluster ->
                runWorkload cluster workload nClients totalCommands
            | nClients <- clientCounts
            ]
        | workload <- [Reads, Writes]
        ],
      bgroup
        ("Sustained load " <> show sustainedCommandsPerClient <> " commands per client")
        [ bgroup
            (show workload)
            [ benchCluster (show nClients <> " clients") nClients $ \cluster ->
                runWorkload cluster workload nClients (nClients * sustainedCommandsPerClient)
            | nClients <- sustainedClientCounts
            ]
        | workload <- [Reads, Writes]
        ]
    ]
  where
    benchCluster name nClients run =
      withResource (startCluster clusterScenario storage network nClients) stopCluster $ \getCluster ->
        bench name $ nfIO (getCluster >>= run)
