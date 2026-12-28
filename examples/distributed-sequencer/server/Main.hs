{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE UndecidableInstances #-}
{-# OPTIONS_GHC -Wno-orphans #-}

import Control.Applicative ((<**>))
import Control.Monad.IO.Class (liftIO)
import Data.Binary (Binary)
import qualified Data.Set as Set
import Data.Void (absurd)
import Data.Word (Word16)
import Distributed.Consensus.Raft
  ( ClusterState (..),
    Implementation (..),
    runRaftServer,
    simpleConfig,
  )
import Distributed.Consensus.Raft.WAL (binaryWALCodec, withPersistence)
import GHC.IO.Handle (BufferMode (LineBuffering), hSetBuffering)
import Network.GRPC.Raft (Node (..), TLSConfig (..), withNetworking)
import Options.Applicative
  ( Alternative (many),
    ParserInfo,
    auto,
    execParser,
    fullDesc,
    header,
    help,
    helper,
    info,
    long,
    metavar,
    option,
    progDesc,
  )
import Sequencer
import Sequencer.Protobuf ()
import qualified System.Directory.OsPath as OsPath (getCurrentDirectory)
import System.FilePath ((</>))
import System.IO (stdout)
import qualified System.OsPath as OS

data RuntimeOpts
  = RuntimeOpts
  { port :: Word16,
    peers :: [Word16]
  }

parseRuntimeOpts :: ParserInfo RuntimeOpts
parseRuntimeOpts =
  info
    (runtimeOpts <**> helper)
    (fullDesc <> progDesc "Start a dseq server" <> header "dseq -- a distributed sequencer backed by Raft")
  where
    runtimeOpts =
      RuntimeOpts
        <$> option
          auto
          ( long "port"
              <> metavar "PORT"
              <> help "Port on which this server listens"
          )
        <*> many
          ( option
              auto
              ( long "peer"
                  <> metavar "PORT"
                  <> help "Port on which a peer listens"
              )
          )

main :: IO ()
main = do
  hSetBuffering stdout LineBuffering

  opts <- execParser parseRuntimeOpts
  cwdOsPath <- OsPath.getCurrentDirectory
  cwd <- OS.decodeUtf cwdOsPath
  let clusterState = InCluster (Set.fromList [Node "127.0.0.1" p | p <- peers opts])
      self = Node "127.0.0.1" (port opts)
      tlsConfig =
        TLSConfig
          { tcCertificate = cwd </> "examples/distributed-sequencer/certificates/test-certificate-unsafe.pem",
            tcPrivateKey = cwd </> "examples/distributed-sequencer/certificates/test-private-key-unsafe.pem",
            tcTrusted = cwd </> "examples/distributed-sequencer/certificates/test-certificate-unsafe.pem"
          }

  withPersistence
    (cwdOsPath OS.</> OS.unsafeEncodeUtf ".dseq" OS.</> OS.unsafeEncodeUtf (show $ port opts))
    binaryWALCodec
    binaryWALCodec
    $ \persist ->
      withNetworking tlsConfig self $ \network -> do
        conf <- simpleConfig self
        runRaftServer
          conf
          clusterState
          mempty
          ( Implementation
              { persistence = persist,
                stateMachine = runSequencer,
                stateMonitor = absurd,
                networking = network,
                tracer = liftIO . print
              }
          )

instance Binary Node
