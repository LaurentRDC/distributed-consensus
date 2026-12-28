{-# LANGUAGE NumericUnderscores #-}

module Main (main) where

import Control.Applicative ((<**>))
import Control.Distributed.Process (NodeId (NodeId), getSelfNode, spawnLocal)
import Control.Distributed.Process.Node (initRemoteTable, newLocalNode, runProcess)
import qualified Control.Distributed.Process.Raft as Process (networking)
import Control.Exception (throwIO)
import Data.List.NonEmpty (NonEmpty ((:|)))
import qualified Data.Map.Strict as Map
import qualified Data.Set as Set
import Data.Void (absurd)
import Distributed.Consensus.Raft (ClusterState (..), Config (..), Implementation (..), runRaftServer)
import Distributed.Consensus.Raft.WAL (binaryWALCodec, withPersistence)
import Gateway (runGateway)
import Network.Socket (HostName)
import Network.Transport.TCP (createTransport, defaultTCPAddr, defaultTCPParameters)
import Network.Transport.TCP.Internal (encodeEndPointAddress)
import Options.Applicative
  ( Alternative (many),
    ParserInfo,
    execParser,
    fullDesc,
    header,
    help,
    helper,
    info,
    long,
    maybeReader,
    metavar,
    option,
    progDesc,
    showDefault,
    strOption,
    value,
  )
import qualified Register
import System.IO (BufferMode (LineBuffering), hSetBuffering, stderr, stdout)
import System.OsPath (unsafeEncodeUtf)
import System.Random.Stateful (randomIO)

data RuntimeOpts = RuntimeOpts
  { host :: HostName,
    port :: String,
    gatewayPort :: String,
    dataDir :: FilePath,
    peers :: [(HostName, String)]
  }

parseRuntimeOpts :: ParserInfo RuntimeOpts
parseRuntimeOpts =
  info
    (runtimeOpts <**> helper)
    (fullDesc <> progDesc "Start a register node" <> header "register-node -- a Raft-replicated register service, for Jepsen")
  where
    runtimeOpts =
      RuntimeOpts
        <$> strOption (long "host" <> metavar "HOST" <> help "Host name other nodes use to reach this node")
        <*> strOption (long "port" <> metavar "PORT" <> value "4000" <> showDefault <> help "Port for Raft traffic")
        <*> strOption (long "gateway-port" <> metavar "PORT" <> value "9000" <> showDefault <> help "Port for the client gateway")
        <*> strOption (long "data-dir" <> metavar "DIR" <> help "Where to store the write-ahead log")
        <*> many (option (maybeReader parsePeer) (long "peer" <> metavar "HOST:PORT" <> help "Another node of the cluster"))

    parsePeer :: String -> Maybe (HostName, String)
    parsePeer s = case break (== ':') s of
      (h, ':' : p) | not (null h), not (null p) -> Just (h, p)
      _ -> Nothing

main :: IO ()
main = do
  hSetBuffering stdout LineBuffering
  hSetBuffering stderr LineBuffering

  opts <- execParser parseRuntimeOpts
  t <- either throwIO pure =<< createTransport (defaultTCPAddr (host opts) (port opts)) defaultTCPParameters
  node <- newLocalNode t initRemoteTable
  seed <- randomIO

  let peerIds = [NodeId (encodeEndPointAddress h p 0) | (h, p) <- peers opts]

  runProcess node $ do
    network <- Process.networking
    nid <- getSelfNode
    _ <- spawnLocal $ runGateway node (nid :| peerIds) (gatewayPort opts)
    withPersistence (unsafeEncodeUtf (dataDir opts)) binaryWALCodec binaryWALCodec $ \persist ->
      runRaftServer
        ( Config
            { nodeId = nid,
              electionTimeoutRange = (150_000, 300_000),
              heartBeatTimeout = 50_000,
              randomSeed = seed,
              -- TODO: configurable I guess
              maxLogLength = Just 10
            }
        )
        (InCluster (Set.fromList peerIds))
        Map.empty
        ( Implementation
            { persistence = persist,
              stateMachine = Register.runCommand,
              stateMonitor = absurd,
              networking = network,
              tracer = const (pure ())
            }
        )
