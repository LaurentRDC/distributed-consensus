{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | Write throughput, modeled after etcd's published benchmark.
--
-- https://etcd.io/docs/v3.5/op-guide/performance/ reports, for a 3-member cluster
-- (8 vCPUs and an SSD per member, plus a separate 16 vCPU machine for clients):
--
--   * 1 client, 10,000 puts: 583 requests/s, 1.6 ms average latency
--   * 1000 clients (over 100 connections), 100,000 puts: 44,341 requests/s, 22 ms average latency
--
-- All puts use sequential 8-byte keys and 256-byte values.
module Main (main) where

import Control.Concurrent.Async (forConcurrently_)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BS8
import Harness
import Test.Tasty (localOption, withResource)
import Test.Tasty.Bench (Benchmark, RelStDev (..), TimeMode (WallTime), bench, bgroup, defaultMain, nfIO)
import Text.Printf (printf)

main :: IO ()
main =
  defaultMain
    [ localOption WallTime $
        localOption (RelStDev 10) $
          bgroup
            "etcd-style puts"
            [ benchPuts nClients total
            | (nClients, total) <- [(1, 2_000), (1000, 100_000)]
            ]
    ]

benchPuts :: Int -> Int -> Benchmark
benchPuts nClients total =
  withResource (startCluster etcdScenario (SimulatedDisk 1_000) (SimulatedLatency 1_000) nClients) stopCluster $ \getCluster ->
    bench (show nClients <> " clients, " <> show total <> " puts") $
      nfIO (getCluster >>= \cluster -> putAll cluster nClients total)
  where
    etcdScenario = clusterScenario {seeds = [1 .. 3], numInitialClusterNodes = 3}

putAll :: Cluster -> Int -> Int -> IO ()
putAll cluster nClients total =
  forConcurrently_ (zip [0 ..] (take nClients cluster.clients)) $ \(c, runCommand) ->
    mapM_ (\ix -> runCommand (Put (BS8.pack (printf "%08d" ix)) value)) [c, c + nClients .. total - 1]
  where
    value = BS.replicate 256 0x61
