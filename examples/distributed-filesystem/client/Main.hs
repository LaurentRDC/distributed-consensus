{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

import Control.Distributed.Process (NodeId (NodeId))
import Control.Distributed.Process.Node (initRemoteTable, newLocalNode, runProcess)
import qualified Control.Distributed.Process.Raft.Client as Client
import Control.Monad.IO.Class (liftIO)
import Data.List.NonEmpty (NonEmpty ((:|)))
import qualified Data.Text as Text
import qualified Data.Text.IO as Text.IO
import FileSystem (FileSystemCommand (..), FileSystemResult (..))
import Network.Socket (HostName)
import Network.Transport.TCP (createTransport, defaultTCPAddr, defaultTCPParameters)
import Network.Transport.TCP.Internal (encodeEndPointAddress)
import Options.Applicative
import System.Exit (exitFailure)

data RuntimeCommand
  = RuntimeCommand
  { rcServer :: HostName,
    rcCommand :: FileSystemCommand
  }

parseRuntimeCommand :: ParserInfo RuntimeCommand
parseRuntimeCommand =
  info
    (runtimeCommand <**> helper)
    ( fullDesc
        <> header "distfs -- client to a distributed in-memory filesystem backed by Raft"
        <> progDesc "distfs client"
    )
  where
    runtimeCommand =
      RuntimeCommand
        <$> strOption
          ( long "port"
              <> metavar "PORT"
              <> help "Port on which this server listens"
              <> value "4000"
              <> showDefault
          )
        <*> hsubparser
          ( command "ls" (info (pure ListDir) (progDesc "List the files in the system."))
              <> command "touch" (info (TouchFile <$> pathParser) (progDesc "Create a file. If one already exists, this command does nothing."))
              <> command "rm" (info (DeleteFile <$> pathParser) (progDesc "Delete an existing file."))
          )

    pathParser = argument str (metavar "PATH")

main :: IO ()
main = do
  opts <- execParser parseRuntimeCommand
  Right t <- createTransport (defaultTCPAddr "localhost" "0") defaultTCPParameters
  node <- newLocalNode t initRemoteTable

  let serverNodeId = NodeId (encodeEndPointAddress "127.0.0.1" (rcServer opts) 0)

  runProcess node $
    Client.withSession (serverNodeId :| []) $ \session -> do
      req <- Client.newRequest session (rcCommand opts)
      let makeRequest =
            Client.sendRequest session maxBound req
              >>= \case
                Left errmsg -> liftIO $ do
                  Text.IO.putStrLn $ Text.show errmsg
                  exitFailure
                Right (FileSystemError err) -> liftIO $ do
                  Text.IO.putStrLn $ Text.show err
                  exitFailure
                Right (FilesFound files) -> liftIO $ mapM_ print files
                Right (FileTouched file) -> liftIO $ print file
                Right (FileDeleted _) -> pure ()
       in makeRequest
