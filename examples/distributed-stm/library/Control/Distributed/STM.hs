{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE RankNTypes #-}

module Control.Distributed.STM
  ( DSTM,
    Atomically,
    withDSTM,
    withDSTMOpts,

    -- ** Configuration
    DSTMOpts (..),

    -- * DVars
    DVar,
    newDVar,
    writeDVar,
    readDVar,
    readDVars,
    modifyDVar,

    -- * Control
    retry,
    orElse,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar)
import qualified Control.Concurrent.STM as STM
import Control.Distributed.Process (NodeId, Process, getSelfNode, link, spawnLocal)
import qualified Control.Distributed.Process.Raft as Process
import qualified Control.Distributed.Process.Raft.Client as Client
import Control.Distributed.STM.Internal
  ( Cell (..),
    DVarId (..),
    DVarUpdates (..),
    Store,
    TxCommand (..),
    TxResult (..),
    Version,
    Write (..),
    WriteError (..),
    emptyStore,
    newest,
    txEngine,
    txMonitor,
    writePayload,
  )
import Control.Exception (Exception, SomeException (SomeException), throwIO)
import Control.Monad
import Control.Monad.Except (ExceptT, MonadError, catchError, runExceptT, throwError)
import Control.Monad.Reader (MonadIO (liftIO), MonadReader (ask), MonadTrans (lift), ReaderT, asks, lift, runReaderT)
import Control.Monad.State.Strict (MonadState, StateT, get, gets, modify', runStateT)
import Data.Binary (Binary, Word64)
import qualified Data.Binary as Binary
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BSL
import Data.Char (isAsciiLower, isDigit, ord)
import Data.Functor ((<&>))
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, listToMaybe)
import Data.Set (Set)
import qualified Data.Set as Set
import Distributed.Consensus.Raft
  ( ClusterState (..),
    Config (..),
    Implementation (..),
    Persistence,
    SessionError (..),
    SessionId,
    nullTracer,
    runRaftServer,
    simpleConfig,
  )
import qualified Distributed.Consensus.Raft.WAL as WAL
import GHC.Generics (Generic)
import System.Directory.OsPath (XdgDirectory (XdgData), getXdgDirectory)
import System.OsPath (OsPath, (</>))
import qualified System.OsPath as OsPath
import Text.Printf (printf)

data Cluster = Cluster
  { clusterCall :: TxCommand -> Process TxResult,
    clusterAwait :: DVarUpdates -> Process TxResult,
    clusterSession :: SessionId,
    clusterNextLocalId :: STM.TVar Word64,
    clusterCache :: STM.TVar (Map DVarId Cell)
  }

-- | Type synonym for a function which can run a 'DSTM' action.
type Atomically = forall a. DSTM a -> Process a

data DSTMOpts = DSTMOpts
  { walDirectory :: !OsPath,
    localConfig :: Config NodeId -> Config NodeId
  }

defaultDSTMOpts :: Process DSTMOpts
defaultDSTMOpts = do
  DSTMOpts
    <$> liftIO (getXdgDirectory XdgData (OsPath.unsafeEncodeUtf "dstm"))
    <*> pure id

-- | Spawn all of the services needed to form a distributed STM cluster.
--
-- @
-- 'withDSTM' peers $ \atomically -> do
--     counter <- atomically $ 'newDVar' (0 :: Int)
--     atomically $ 'modifyDVar' counter succ
-- @
--
-- 'withDSTM' will use sensible defaults for the underlying Raft cluster
-- If you need to tune performance characteristics, or decide where the persisted
-- data should be stored, see 'withDSTMOpts'
withDSTM ::
  [NodeId] ->
  (Atomically -> Process r) ->
  Process r
withDSTM peers body = do
  opts <- defaultDSTMOpts
  withDSTMOpts opts peers body

withDSTMOpts ::
  DSTMOpts ->
  [NodeId] ->
  (Atomically -> Process r) ->
  Process r
withDSTMOpts opts peers body = do
  nid <- getSelfNode
  WAL.withPersistence
    (walDirectory opts </> encodeNodeId nid)
    WAL.binaryWALCodec
    WAL.binaryWALCodec
    $ \persist -> do
      spawnLocal (serverProcess persist opts peers) >>= link
      cs <- cluster (fromMaybe nid $ listToMaybe peers)
      body (runAtomically cs)
  where
    encodeNodeId :: NodeId -> OsPath
    encodeNodeId = OsPath.unsafeEncodeUtf . concatMap escape . show
      where
        escape c
          -- Note that uppercase characters are escaped because some filesystems (e.g. MacOS's)
          -- are case-insensitive
          | isAsciiLower c || isDigit c || c `elem` ".-" = [c]
          | otherwise = printf "%%%02x" (ord c)

serverProcess ::
  Persistence TxCommand NodeId TxResult Store Process ->
  DSTMOpts ->
  [NodeId] ->
  Process ()
serverProcess persist opts peers = do
  let clusterState = InCluster (Set.fromList peers)
  network <- Process.networking
  nid <- getSelfNode
  conf <- simpleConfig nid
  runRaftServer
    (localConfig opts conf)
    clusterState
    emptyStore
    ( Implementation
        { persistence = persist,
          stateMachine = txEngine,
          stateMonitor = txMonitor,
          networking = network,
          tracer = nullTracer
        }
    )

cluster :: NodeId -> Process Cluster
cluster leader = do
  clientVar <- liftIO newEmptyMVar
  clientSessionProcess <- spawnLocal $ do
    Client.withSession (leader :| []) $ \session -> do
      let sid = Client.sessionId session
      liftIO (putMVar clientVar (session, sid))
      forever $ liftIO (threadDelay 1_000_000)

  link clientSessionProcess

  (session, sess) <- liftIO (readMVar clientVar)

  let callClient command = do
        -- We re-use the same request until success. In the future,
        -- client requests will be de-duplicated, in which case
        -- re-using the request buys us safety for free
        Client.withRequest session command $ \req ->
          let send = do
                Client.sendRequest req 1_000_000
                  >>= \case
                    Left NoKnownLeader -> do
                      -- TODO: proper retrying
                      liftIO (threadDelay 100_000)
                      send
                    Left Timeout -> do
                      -- TODO: proper retrying
                      liftIO (threadDelay 100_000)
                      send
                    Left (ExpiredSession _) -> liftIO $ throwIO $ userError "Unexpected expired session response"
                    Left MonitorFailed -> liftIO $ throwIO $ userError "Unexpected monitor failure response"
                    Right x -> pure x
           in send

  let await monitor = do
        Client.awaitMonitor session monitor >>= \case
          Left NoKnownLeader -> do
            -- TODO: proper retrying
            liftIO (threadDelay 100_000)
            await monitor
          Left Timeout -> liftIO $ throwIO $ userError "Unexpected Timeout response"
          Left (ExpiredSession _) -> liftIO $ throwIO $ userError "Unexpected Expired session response"
          -- Our monitor compares versions, so checking the current state is enough
          Left MonitorFailed -> await monitor
          Right x -> pure x

  Cluster callClient await sess <$> liftIO (STM.newTVarIO 0) <*> liftIO (STM.newTVarIO mempty)

data TxLog = TxLog
  { txReads :: Map DVarId Cell,
    txWrites :: Map DVarId Write,
    txCached :: Bool -- if True, then the transaction needs to be validated despite only having reads
  }

data Signal
  = -- | Read set
    Retry (Map DVarId Version)
  | Failure SomeException
  | -- | A read is out-of-date; these are the current values
    Stale (Map DVarId Cell)
  deriving (Show)

instance Exception Signal

newtype BadDecode = BadDecode String
  deriving (Show)

instance Exception BadDecode

newtype InternalError = InternalError String
  deriving (Show)

instance Exception InternalError

remember :: Cluster -> Map DVarId Cell -> Process ()
remember cs = liftIO . STM.atomically . STM.modifyTVar' (clusterCache cs) . newest

refresh :: Cluster -> Map DVarId (Maybe Cell) -> Process (Map DVarId Cell)
refresh cs conflicts = let cells = Map.mapMaybe id conflicts in cells <$ remember cs cells

fetch :: Cluster -> Map DVarId Version -> Set DVarId -> Process (Either (Map DVarId Cell) (Map DVarId Cell))
fetch cs readSet dids =
  clusterCall cs (Fetch readSet dids) >>= \case
    Values cells -> Right cells <$ remember cs cells
    Conflict conflicts -> Left <$> refresh cs conflicts
    Rejected errs -> rejected errs
    Committed {} -> liftIO $ throwIO $ Failure (SomeException $ InternalError "Unexpected 'Committed' response")

commit :: Cluster -> Map DVarId Version -> Map DVarId Write -> Process (Maybe (Map DVarId Cell))
commit cs readSet writeSet =
  clusterCall cs (Commit readSet writeSet) >>= \case
    Committed version -> Nothing <$ remember cs (Map.map (Cell version . writePayload) writeSet)
    Conflict conflicts -> Just <$> refresh cs conflicts
    Rejected errs -> rejected errs
    Values {} -> liftIO $ throwIO $ Failure (SomeException $ InternalError "Unexpected 'Values' response")

rejected :: Map DVarId WriteError -> Process a
rejected errs = liftIO $ throwIO $ Failure $ SomeException $ case Map.elems errs of
  NoSuchDVar : _ -> InternalError "No such DVar"
  _ -> InternalError "Rejected"

newtype DSTM a
  = DSTM (ExceptT Signal (StateT TxLog (ReaderT Cluster Process)) a)
  deriving newtype
    ( Functor,
      Applicative,
      Monad,
      MonadReader Cluster,
      MonadState TxLog,
      MonadError Signal
    )

liftProcess :: Process a -> DSTM a
liftProcess = DSTM . lift . lift . lift

runAtomically :: Cluster -> DSTM a -> Process a
runAtomically cs (DSTM body) = attempt mempty
  where
    attempt rs = do
      (r, tx) <-
        runReaderT
          ( runStateT
              (runExceptT body)
              (TxLog {txReads = rs, txWrites = mempty, txCached = False})
          )
          cs
      case r of
        Left (Failure exc) -> liftIO $ throwIO exc
        Left (Stale fresh) -> attempt (Map.union fresh (txReads tx))
        Left (Retry readSet) -> do
          cs.clusterAwait (AnyOf readSet) >>= \case
            Values newReads -> remember cs newReads >> attempt newReads
            _ -> liftIO $ throwIO $ userError "Unexpected non-Values response"
        Right a
          | Map.null (txWrites tx) ->
              if txCached tx
                then
                  fetch cs (Map.map cVersion (txReads tx)) mempty >>= \case
                    Left fresh -> attempt (Map.union fresh (txReads tx))
                    Right _ -> pure a
                else pure a
          | otherwise ->
              commit cs (Map.map cVersion (txReads tx)) (txWrites tx) >>= \case
                Nothing -> pure a
                Just fresh -> attempt (Map.union fresh (txReads tx))

newtype DVar a = DVar DVarId
  deriving (Show, Generic)

instance Binary (DVar a)

newDVar :: (Binary a) => a -> DSTM (DVar a)
newDVar x = do
  c <- ask
  localIdVar <- asks clusterNextLocalId
  counter <- DSTM $ liftIO $ STM.atomically $ STM.stateTVar localIdVar (\n -> (n, succ n))
  let tid = DVarId (clusterSession c) counter
  modify' $ \tx -> tx {txWrites = Map.insert tid (Create (BS.toStrict $ Binary.encode x)) (txWrites tx)}
  pure $ DVar tid

writeDVar :: (Binary a) => DVar a -> a -> DSTM ()
writeDVar (DVar tid) x = modify' $ \tx -> tx {txWrites = Map.alter put tid (txWrites tx)}
  where
    bytes = BS.toStrict (Binary.encode x)
    -- This might seem strange, but recall that 'Create' here means we created
    -- the variable in this transaction, which is fine
    put (Just (Create {})) = Just (Create bytes)
    put _ = Just (Update bytes)

load :: Set DVarId -> DSTM ()
load tids = do
  cs <- ask
  tx <- get
  cache <- liftProcess $ liftIO $ STM.readTVarIO (clusterCache cs)
  let missing = tids Set.\\ (Map.keysSet (txReads tx) <> Map.keysSet (txWrites tx))
      hits = Map.restrictKeys cache missing
      absent = missing Set.\\ Map.keysSet hits
      reads' = Map.union (txReads tx) hits
  unless (Map.null hits) $ modify' $ \t -> t {txReads = reads', txCached = True}
  unless (Set.null absent) $
    liftProcess (fetch cs (Map.map cVersion reads') absent)
      >>= \case
        Left fresh -> throwError (Stale fresh)
        -- A successful fetch also validates all previous reads
        Right cells -> modify' $ \t -> t {txReads = Map.union cells (txReads t), txCached = False}

-- | Read multiple DVars. Prefer this to multiple 'readDVar' when the DVars are
-- known in advance, as this requires fewer round trips to the cluster.
readDVars :: (Binary a) => [DVar a] -> DSTM [a]
readDVars vs = load (Set.fromList [tid | DVar tid <- vs]) >> traverse readDVar vs

-- | Read the value of a 'DVar'.
--
-- If you're going to read multiple 'DVar's, prefer 'readDVars', which is far more efficient.
readDVar :: (Binary a) => DVar a -> DSTM a
readDVar (DVar tid) = do
  load (Set.singleton tid)
  tx <- get
  bytes <- case (Map.lookup tid (txWrites tx), Map.lookup tid (txReads tx)) of
    (Just w, _) -> pure (writePayload w)
    (_, Just cell) -> pure cell.cValue
    _ -> throwError (Failure (SomeException (InternalError "DVar was not loaded")))

  either
    (\(_, _, errmsg) -> throwError (Failure (SomeException (BadDecode errmsg))))
    ( \(unconsumed, _, decoded) ->
        if BSL.null unconsumed
          then pure decoded
          else
            throwError (Failure (SomeException (BadDecode "Input not fully consumed")))
    )
    $ Binary.decodeOrFail (BS.fromStrict bytes)

modifyDVar :: (Binary a) => DVar a -> (a -> a) -> DSTM ()
modifyDVar v f = readDVar v <&> f >>= writeDVar v

retry :: DSTM a
retry = do
  gets (Map.map cVersion . txReads) >>= throwError . Retry

orElse :: DSTM a -> DSTM a -> DSTM a
orElse left right = do
  saved <- gets txWrites
  left `catchError` \case
    Retry _ -> modify' (\tx -> tx {txWrites = saved}) >> right
    e -> throwError e
