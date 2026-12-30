{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}

-- | A line-oriented TCP gateway between Jepsen clients and the Raft cluster.
-- This is required because session management falls squarely out of
-- Jepsen's concern. Therefore, there needs to be an intermediary
-- between Jepsen's control node and the cluster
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
import Control.Exception (IOException, bracket, finally, onException, try)
import Control.Monad (forever, void, when)
import Control.Monad.IO.Class (liftIO)
import Data.IORef (IORef, atomicWriteIORef, newIORef, readIORef)
import Data.List.NonEmpty (NonEmpty)
import Data.Void (Void)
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

data Live
  = Live
      Session
      (MVar ()) -- expired

type Session = Client.ClientSession Command Void NodeId Result Process

runGateway :: LocalNode -> NonEmpty NodeId -> String -> Process ()
runGateway node cluster port = liftIO $ do
  current <- newIORef Nothing
  bracket (startListener port (serveConnection node current)) id . const $
    runProcess node . forever $ do
      attempt <- spawnLocal (serveSession cluster current)
      ref <- monitor attempt
      receiveWait
        [ matchIf
            (\(ProcessMonitorNotification ref' _ _) -> ref' == ref)
            (\(ProcessMonitorNotification _ _ reason) -> liftIO $ logLine ("session ended (" <> show reason <> "), reopening"))
        ]
      liftIO $ threadDelay 1_000_000

serveSession :: NonEmpty NodeId -> IORef (Maybe Live) -> Process ()
serveSession cluster current = do
  expired <- liftIO newEmptyMVar
  Client.withSession cluster $ \session -> liftIO $ do
    logLine "session registered"
    atomicWriteIORef current (Just (Live session expired))
    takeMVar expired `finally` atomicWriteIORef current Nothing

logLine :: String -> IO ()
logLine = hPutStrLn stderr . ("gateway: " <>)

startListener :: String -> (Handle -> IO ()) -> IO (IO ())
startListener port serve = do
  addr : _ <- getAddrInfo (Just defaultHints {addrFlags = [AI_PASSIVE], addrSocketType = Stream}) Nothing (Just port)
  sock <- openSocket addr
  ( do
      setSocketOption sock ReuseAddr 1
      bind sock (addrAddress addr)
      listen sock 128
    )
    `onException` close sock
  let acceptLoop = forever $ do
        (conn, _) <- accept sock
        h <- socketToHandle conn ReadWriteMode
        hSetBuffering h LineBuffering
        void $ forkIO (serve h `finally` hClose h)
  acceptor <- forkIO acceptLoop
  pure (killThread acceptor >> close sock)

serveConnection :: LocalNode -> IORef (Maybe Live) -> Handle -> IO ()
serveConnection node current h = loop
  where
    loop = do
      line <- try (hGetLine h) :: IO (Either IOException String)
      case line of
        Left _ -> pure () -- connection closed
        Right l -> do
          reply <- handleLine node current l
          sent <- try (hPutStrLn h (renderResponse reply)) :: IO (Either IOException ())
          case (sent, reply) of
            (Left _, _) -> pure ()
            (_, Info ExpiredSession) -> pure ()
            _ -> loop

handleLine :: LocalNode -> IORef (Maybe Live) -> String -> IO Response
handleLine node current line = case parseRequest line of
  Nothing -> pure BadRequest
  Just cmd ->
    readIORef current >>= \case
      Nothing -> pure (Fail NoSession)
      Just (Live session expired) -> do
        result <- newEmptyMVar
        runProcess node $
          liftIO . putMVar result
            =<< Client.withRequest session cmd (`Client.sendRequest` 2_000_000)
        tryTakeMVar result >>= \case
          Nothing -> pure (Info InternalError)
          Just outcome -> do
            let response = fromOutcome outcome
            when (response == Info ExpiredSession) $
              void (tryPutMVar expired ())
            pure response

-- | Parsing input from Jepsen's control node. Expecting one of:
--
-- * @r KEY@
-- * @w KEY VALUE@
-- * @cas KEY EXPECTED NEW@
parseRequest :: String -> Maybe Command
parseRequest line = case words line of
  ["r", k] -> ReadKey <$> readMaybe k
  ["w", k, v] -> WriteKey <$> readMaybe k <*> readMaybe v
  ["cas", k, old, new] -> CompareAndSwapKey <$> readMaybe k <*> readMaybe old <*> readMaybe new
  _ -> Nothing

data Response
  = Ok Success
  | Fail Failure
  | Info Indeterminate
  | BadRequest
  deriving (Eq, Show)

data Success
  = Acknowledged
  | ReadValue (Maybe Int)
  deriving (Eq, Show)

data Failure
  = CompareMismatch
  | NoSession
  deriving (Eq, Show)

data Indeterminate
  = Timeout
  | NoLeader
  | ExpiredSession
  | InternalError
  deriving (Eq, Show)

fromOutcome :: Either Client.SessionError Result -> Response
fromOutcome = \case
  Right (Value v) -> Ok (ReadValue v)
  Right Written -> Ok Acknowledged
  Right CompareAndSwapSuccess -> Ok Acknowledged
  Right CompareAndSwapFailed -> Fail CompareMismatch
  Left Client.Timeout -> Info Timeout
  Left Client.NoKnownLeader -> Info NoLeader
  Left (Client.ExpiredSession _) -> Info ExpiredSession
  Left Client.MonitorFailed -> error "unreachable: only returned for monitors"

renderResponse :: Response -> String
renderResponse = \case
  Ok Acknowledged -> "ok"
  Ok (ReadValue Nothing) -> "ok nil"
  Ok (ReadValue (Just v)) -> "ok " <> show v
  Fail CompareMismatch -> "fail"
  Fail NoSession -> "fail no-session"
  Info Timeout -> "info timeout"
  Info NoLeader -> "info no-leader"
  Info ExpiredSession -> "info expired-session"
  Info InternalError -> "info internal-error"
  BadRequest -> "error bad-request"
