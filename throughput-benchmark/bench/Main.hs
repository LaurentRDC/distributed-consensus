{-# LANGUAGE LambdaCase #-}

-- | This module contains a load generator that is modelled on @etcd@'s @benchmark put@.
--
-- Each client puts unique sequential 8-byte keys with 256-byte values, one at a time. Multiple
-- clients are spread over multiple sessions.
module Main (main) where

import Control.Concurrent.Async (forConcurrently_)
import Control.Exception (throwIO)
import Control.Monad (forM_)
import Data.Bits (shiftR, (.&.), (.|.))
import Data.ByteString qualified as BS
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.List (sort)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Void (Void)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import KV (Operation (..), Revision)
import KV.Protobuf ()
import Network.GRPC.Raft (Node (..))
import Network.GRPC.Raft.Client qualified as Client
import Options.Applicative
import Text.Printf (printf)

type Session = Client.ClientSession Operation Void Node Revision IO

data Options = Options
  { server :: Node,
    sessions :: Int,
    clients :: Int,
    total :: Int
  }

node :: ReadM Node
node = eitherReader $ \s -> case break (== ':') s of
  (host, ':' : port) | not (null host), [(p, "")] <- reads port -> Right (Node host p)
  _ -> Left "expected HOST:PORT"

options :: Parser Options
options =
  Options
    <$> option node (long "server" <> metavar "HOST:PORT" <> help "Cluster server (can be any of them)")
    <*> option auto (long "sessions" <> value 10)
    <*> option auto (long "clients" <> value 1000)
    <*> option auto (long "total" <> value 100_000 <> help "Total number of puts to perform")

main :: IO ()
main = do
  opts <- execParser (info options mempty)
  withSessions (sessions opts) (server opts :| []) $ \sessionOf -> do
    latencies <- newIORef []
    start <- getMonotonicTimeNSec
    forConcurrently_ [0 .. clients opts - 1] $ \c -> do
      forM_ [c, c + clients opts .. total opts - 1] $ \i -> do
        t0 <- getMonotonicTimeNSec
        put (sessionOf c) (Put (key (fromIntegral i)) (BS.replicate 256 0x78))
        t1 <- getMonotonicTimeNSec
        atomicModifyIORef' latencies (\ls -> (t1 - t0 : ls, ()))
    end <- getMonotonicTimeNSec
    sorted <- sort <$> readIORef latencies
    let secs = fromIntegral (end - start) / 1e9 :: Double
        ms x = fromIntegral x / 1e6 :: Double
        pct p = ms (sorted !! floor (p * fromIntegral (length sorted) :: Double))
    printf "requests/sec: %.1f\n" (fromIntegral (total opts) / secs)
    printf "latency ms:   mean %.1f  p50 %.1f  p99 %.1f\n" (ms (sum sorted) / fromIntegral (length sorted)) (pct 0.5) (pct 0.99)
  where
    key :: Word64 -> BS.ByteString
    key n = BS.take 8 (BS.pack (varint (n * 2)) <> BS.replicate 8 0)
    -- Re-using the same encoding as etcd's varint keys
    varint u
      | u < 0x80 = [fromIntegral u]
      | otherwise = fromIntegral (u .&. 0x7f .|. 0x80) : varint (u `shiftR` 7)

withSessions :: Int -> NonEmpty Node -> ((Int -> Session) -> IO a) -> IO a
withSessions n seeds k = go n []
  where
    go 0 acc = k (\c -> acc !! (c `mod` n))
    go remaining acc = Client.withSession "/certs/unsafe-cert.pem" seeds $ \s -> go (remaining - 1 :: Int) (s : acc)

put :: Session -> Operation -> IO ()
put session op = Client.withRequest session op $ \req ->
  let attempt =
        Client.sendRequest req 5_000_000 >>= \case
          Right _ -> pure ()
          Left e@(Client.ExpiredSession _) -> throwIO e
          Left _ -> attempt -- infinite retries
   in attempt
