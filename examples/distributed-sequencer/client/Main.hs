{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

import Control.Monad.IO.Class (liftIO)
import Data.List.NonEmpty (NonEmpty ((:|)))
import qualified Data.Text as Text
import qualified Data.Text.IO as Text.IO
import Data.Void (Void)
import Data.Word (Word16)
import Network.GRPC.Raft (Node (..))
import qualified Network.GRPC.Raft.Client as Client
import Options.Applicative
import Sequencer (Operation (..), SequenceCounter)
import Sequencer.Protobuf ()
import System.Directory (getCurrentDirectory)
import System.Exit (exitFailure)
import System.FilePath ((</>))

data RuntimeCommand
  = RuntimeCommand
  { rcServer :: Word16,
    rcCommand :: Operation
  }

parseRuntimeCommand :: ParserInfo RuntimeCommand
parseRuntimeCommand =
  info
    (runtimeCommand <**> helper)
    ( fullDesc
        <> header "dseq -- client to a distributed sequencer backed by Raft"
        <> progDesc "dseq client"
    )
  where
    runtimeCommand =
      RuntimeCommand
        <$> option
          auto
          ( long "port"
              <> metavar "PORT"
              <> help "Port on which this server listens"
              <> value 4000
              <> showDefault
          )
        <*> hsubparser
          ( command
              "peek"
              ( info
                  (Peek <$> argument str (metavar "SEQ_NAME"))
                  (progDesc "Peek at the next sequence number for the associated sequence name")
              )
              <> command
                "next"
                ( info
                    (Next <$> argument str (metavar "SEQ_NAME"))
                    (progDesc "Assign a sequence number for the associated sequence name")
                )
          )

main :: IO ()
main = do
  opts <- execParser parseRuntimeCommand
  cwd <- getCurrentDirectory
  let trusted = cwd </> "examples/distributed-sequencer/certificates/test-certificate-unsafe.pem"
      serverNodeId = Node "127.0.0.1" (rcServer opts)
  Client.withSession @Operation @Void
    trusted
    (serverNodeId :| [])
    $ \session -> do
      Client.withRequest session (rcCommand opts) $ \req ->
        Client.sendRequest req maxBound
          >>= \case
            Left errmsg -> liftIO $ do
              Text.IO.putStrLn $ Text.show errmsg
              exitFailure
            Right (s :: SequenceCounter) -> liftIO $ Text.IO.putStrLn $ Text.show s
