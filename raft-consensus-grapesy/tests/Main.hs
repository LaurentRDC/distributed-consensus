module Main (main) where

import Test.Network.GRPC.Raft (tests)
import Test.Tasty (defaultMain)

main :: IO ()
main = defaultMain tests
