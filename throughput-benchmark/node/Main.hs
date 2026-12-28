{-# OPTIONS_GHC -Wno-orphans #-}

module Main (main) where

import Codec.Serialise (Serialise, deserialiseOrFail, serialiseIncremental)
import Data.Bifunctor (first)
import Data.Binary (Binary)
import Data.ByteString.Lazy qualified as BL
import Data.Set qualified as Set
import Data.Void (absurd)
import Distributed.Consensus.Raft (ClusterState (..), Implementation (..), nullTracer, runRaftServer, simpleConfig)
import Distributed.Consensus.Raft.Serialise.Instances ()
import Distributed.Consensus.Raft.WAL (RaftRecord, WALCodec (..), withPersistence)
import KV (emptyStore, runKV)
import KV.Protobuf ()
import Network.GRPC.Raft (Node (..), TLSConfig (..), withNetworking)
import Options.Applicative
import System.OsPath (encodeUtf)

data Options = Options
  { self :: Node,
    peers :: [Node],
    dataDir :: FilePath
  }

node :: ReadM Node
node = eitherReader $ \s -> case break (== ':') s of
  (host, ':' : port) | not (null host), [(p, "")] <- reads port -> Right (Node host p)
  _ -> Left "expected HOST:PORT"

options :: Parser Options
options =
  Options
    <$> option node (long "self" <> metavar "HOST:PORT")
    <*> many (option node (long "peer" <> metavar "HOST:PORT"))
    <*> strOption (long "data" <> metavar "DIR")

main :: IO ()
main = do
  opts <- execParser (info options mempty)
  dir <- encodeUtf (dataDir opts)
  config <- simpleConfig (self opts)
  withPersistence dir serialiseWALCodec serialiseWALCodec $ \persist ->
    withNetworking unsafeTLS (self opts) $ \network ->
      runRaftServer
        config
        (InCluster (Set.fromList (peers opts)))
        emptyStore
        Implementation
          { persistence = persist,
            stateMachine = runKV,
            stateMonitor = absurd,
            networking = network,
            tracer = nullTracer
          }
  where
    unsafeTLS = TLSConfig "/certs/unsafe-cert.pem" "/certs/unsafe-key.pem" "/certs/unsafe-cert.pem"

    serialiseWALCodec :: (Serialise a) => WALCodec a
    serialiseWALCodec =
      WALCodec
        { encodeEntry = serialiseIncremental,
          decodeEntry = first show . deserialiseOrFail . BL.fromStrict
        }

instance (Ord node, Serialise node, Serialise entry) => Serialise (RaftRecord entry node)

instance Serialise Node

-- Still needed for the small files (term, vote, commit index) of the write-ahead log
instance Binary Node
