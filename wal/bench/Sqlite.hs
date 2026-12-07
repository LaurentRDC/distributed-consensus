{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}

import Control.Concurrent.Async (async, forConcurrently_, race, wait)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Monad (replicateM, replicateM_)
import Data.ByteString (StrictByteString)
import qualified Data.ByteString as BS
import Data.Foldable (toList)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.List.NonEmpty (NonEmpty)
import qualified Data.List.NonEmpty as NonEmpty
import Data.String (fromString)
import Database.SQLite.Simple
  ( Only (..),
    close,
    execute,
    executeMany,
    execute_,
    fold_,
    open,
    withImmediateTransaction,
  )
import System.Directory (removePathForcibly)
import System.FilePath ((</>))
import System.IO.Temp (createTempDirectory, getCanonicalTemporaryDirectory)
import System.IO.WAL
import System.OsPath (encodeFS)
import Test.Tasty (localOption, withResource)
import Test.Tasty.Bench

main :: IO ()
main =
  let withBackends :: (Backend -> Benchmark) -> [Benchmark]
      withBackends f = map f backends
   in defaultMain . map (localOption WallTime) $
        [ bgroup "append" $
            withBackends $ \backend -> withStore backend 0 nothing $ \getStore ->
              bench (backendName backend) $ whnfIO (getStore >>= \store -> storeAppend store entry),
          bgroup "appendMany" $
            [ bgroup (show batchSize) $
                withBackends $ \backend -> withStore backend 0 nothing $ \getStore ->
                  bench (backendName backend) $ whnfIO (getStore >>= \store -> storeAppendMany store batch)
            | batchSize <- [100, 1_000, 10_000],
              let batch = NonEmpty.fromList (replicate batchSize entry)
            ],
          bgroup ("concurrent append (" <> show totalWrites <> " total writes)") $
            [ bgroup (show numThreads <> " threads") $
                withBackends $ \backend -> withStore backend numThreads nothing $ \getStore ->
                  bench (backendName backend) $ whnfIO $ do
                    store <- getStore
                    forConcurrently_ (take numThreads (storeWriters store)) $ \write ->
                      replicateM_ (totalWrites `div` numThreads) (write entry)
            | numThreads <- [1, 4, 8, 32]
            ],
          bgroup ("replay (" <> show replayEntries <> " entries)") $
            withBackends $ \backend ->
              withStore backend 0 populate $ \getStore ->
                bench (backendName backend) $ whnfIO (getStore >>= storeReplay)
        ]
  where
    entry = BS.replicate 1024 0x08
    totalWrites = 128
    replayEntries = 10_000
    nothing = const (pure ())
    populate store = storeAppendMany store (NonEmpty.fromList (replicate replayEntries entry))

data Store = Store
  { storeAppend :: StrictByteString -> IO (),
    storeAppendMany :: NonEmpty StrictByteString -> IO (),
    storeWriters :: [StrictByteString -> IO ()],
    storeReplay :: IO Int
  }

data Backend = Backend
  { backendName :: String,
    openStore :: Int -> FilePath -> IO (Store, IO ())
  }

walBackend :: Backend
walBackend = Backend "wal" $ \_ dir -> do
  osDir <- encodeFS (dir </> "wal")
  let config = WALConfig {directory = osDir, maxSegmentBytes = maxBound}
  (wal, closeWal) <- fromBracket (withWriteAheadLog rawWALCodec config)
  let replay = do
        total <- newIORef 0
        replayAll wal $ \entry -> modifyIORef' total (+ BS.length entry)
        readIORef total
  pure
    ( Store
        { storeAppend = append wal,
          storeAppendMany = appendMany wal,
          storeWriters = repeat (append wal),
          storeReplay = replay
        },
      closeWal
    )
  where
    fromBracket :: ((a -> IO ()) -> IO ()) -> IO (a, IO ())
    fromBracket with = do
      ready <- newEmptyMVar
      release <- newEmptyMVar
      worker <- async $ with $ \a -> putMVar ready a >> takeMVar release
      outcome <- race (wait worker) (takeMVar ready)
      case outcome of
        Left () -> fail "bracket finished without providing a resource"
        Right a -> pure (a, putMVar release () >> wait worker)

sqliteBackend :: String -> String -> String -> Backend
sqliteBackend name journalMode synchronous = Backend name $ \writers dir -> do
  let path = dir </> "log.db"
      connect = do
        conn <- open path
        mapM_
          (execute_ conn . fromString)
          [ "PRAGMA journal_mode=" <> journalMode,
            "PRAGMA synchronous=" <> synchronous,
            -- To mimic the durability of 'wal' on MacOS
            "PRAGMA fullfsync=ON",
            "PRAGMA checkpoint_fullfsync=ON",
            "PRAGMA busy_timeout=600000"
          ]
        pure conn
  primary <- connect
  execute_ primary "CREATE TABLE log (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)"
  extra <- replicateM writers connect
  let insert conn payload = execute conn "INSERT INTO log (payload) VALUES (?)" (Only payload)
  pure
    ( Store
        { storeAppend = insert primary,
          storeAppendMany =
            withImmediateTransaction primary
              . executeMany primary "INSERT INTO log (payload) VALUES (?)"
              . map Only
              . toList,
          storeWriters = map insert extra,
          storeReplay =
            fold_ primary "SELECT payload FROM log ORDER BY id" 0 $ \total (Only payload) ->
              pure $! total + BS.length payload
        },
      mapM_ close (primary : extra)
    )

backends :: [Backend]
backends =
  [ walBackend,
    sqliteBackend "sqlite (WAL mode)" "WAL" "FULL",
    sqliteBackend "sqlite (rollback journal)" "DELETE" "FULL"
  ]

withStore :: Backend -> Int -> (Store -> IO ()) -> (IO Store -> Benchmark) -> Benchmark
withStore backend writers prepare k =
  withResource acquire release (k . fmap fst)
  where
    acquire = do
      tmp <- getCanonicalTemporaryDirectory
      dir <- createTempDirectory tmp "wal-vs-sqlite"
      (store, closeStore) <- openStore backend writers dir
      prepare store
      pure (store, closeStore >> removePathForcibly dir)
    release :: (Store, IO ()) -> IO ()
    release = snd
