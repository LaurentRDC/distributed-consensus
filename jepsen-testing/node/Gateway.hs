{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}

-- | A line-oriented TCP gateway between Jepsen clients and the Raft cluster.
--
-- TODO: a servant-based networking interface for `raft-consensus`!
module Gateway (runGateway) where

import Control.Concurrent (forkIO, killThread, threadDelay)
import Control.Concurrent.MVar
  ( MVar,
    newEmptyMVar,
    putMVar,
    takeMVar,
    tryPutMVar,
    tryTakeMVar,
  )
import Control.Distributed.Process
  ( NodeId,
    Process,
    ProcessMonitorNotification (..),
    matchIf,
    monitor,
    receiveWait,
    spawnLocal,
  )
import Control.Distributed.Process.Node (LocalNode, runProcess)
import qualified Control.Distributed.Process.Raft.Client as Client
import Control.Exception (IOException, bracket, finally, try)
import Control.Monad (forever, void)
import Control.Monad.IO.Class (liftIO)
import Data.List.NonEmpty (NonEmpty)
import Network.Socket
  ( AddrInfo (..),
    AddrInfoFlag (AI_PASSIVE),
    SocketOption (ReuseAddr),
    SocketType (Stream),
    accept,
    bind,
    close,
    defaultHints,
    getAddrInfo,
    listen,
    openSocket,
    setSocketOption,
    socketToHandle,
  )
import Register (Command (..), Result (..))
import System.IO
  ( BufferMode (LineBuffering),
    Handle,
    IOMode (ReadWriteMode),
    hClose,
    hGetLine,
    hPutStrLn,
    hSetBuffering,
    stderr,
  )
import Text.Read (readMaybe)

runGateway :: LocalNode -> NonEmpty NodeId -> String -> Process ()
runGateway node cluster port = forever $ do
  attempt <- spawnLocal (serveSession node cluster port)
  ref <- monitor attempt
  receiveWait
    [ matchIf
        (\(ProcessMonitorNotification ref' _ _) -> ref' == ref)
        (\(ProcessMonitorNotification _ _ reason) -> liftIO $ hPutStrLn stderr ("gateway: session ended (" <> show reason <> "), reopening"))
    ]
  liftIO $ threadDelay 1_000_000

serveSession :: LocalNode -> NonEmpty NodeId -> String -> Process ()
serveSession node cluster port = do
  expired <- liftIO newEmptyMVar
  Client.withSession cluster $ \session ->
    liftIO . withListener port (serveConnection node session expired) $
      takeMVar expired

type Session = Client.ClientSession Command NodeId Result Process

withListener :: String -> (Handle -> IO ()) -> IO a -> IO a
withListener port serve action = do
  addr : _ <- getAddrInfo (Just defaultHints {addrFlags = [AI_PASSIVE], addrSocketType = Stream}) Nothing (Just port)
  bracket (openSocket addr) close $ \sock -> do
    setSocketOption sock ReuseAddr 1
    bind sock (addrAddress addr)
    listen sock 128
    let acceptLoop = forever $ do
          (conn, _) <- accept sock
          h <- socketToHandle conn ReadWriteMode
          hSetBuffering h LineBuffering
          void $ forkIO (serve h `finally` hClose h)
    bracket (forkIO acceptLoop) killThread (const action)

serveConnection :: LocalNode -> Session -> MVar () -> Handle -> IO ()
serveConnection node session expired h = loop
  where
    loop = do
      line <- try (hGetLine h) :: IO (Either IOException String)
      case line of
        Left _ -> pure () -- connection closed
        Right l -> do
          reply <- handleLine node session expired l
          sent <- try (hPutStrLn h reply) :: IO (Either IOException ())
          case (sent, reply) of
            (Left _, _) -> pure ()
            (_, "info expired-session") -> pure ()
            _ -> loop

handleLine :: LocalNode -> Session -> MVar () -> String -> IO String
handleLine node session expired line = case parse (words line) of
  Nothing -> pure "error bad-request"
  Just cmd -> do
    result <- newEmptyMVar
    runProcess node $
      liftIO . putMVar result
        =<< Client.withRequest session cmd (`Client.sendRequest` 2_000_000)
    tryTakeMVar result >>= \case
      Nothing -> pure "info internal-error"
      Just outcome -> respond outcome
  where
    respond outcome = case outcome of
      Right (Value (Just v)) -> pure ("ok " <> show v)
      Right (Value Nothing) -> pure "ok nil"
      Right Written -> pure "ok"
      Right CompareAndSwapSuccess -> pure "ok"
      Right CompareAndSwapFailed -> pure "fail"
      Left Client.Timeout -> pure "info timeout"
      Left Client.NoKnownLeader -> pure "info no-leader"
      Left (Client.ExpiredSession _) -> do
        void $ tryPutMVar expired ()
        pure "info expired-session"

    parse ["r", k] = ReadKey <$> readMaybe k
    parse ["w", k, v] = WriteKey <$> readMaybe k <*> readMaybe v
    parse ["cas", k, old, new] = CompareAndSwapKey <$> readMaybe k <*> readMaybe old <*> readMaybe new
    parse _ = Nothing
