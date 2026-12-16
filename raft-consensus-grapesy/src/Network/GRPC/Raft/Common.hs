{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ImportQualifiedPost #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module Network.GRPC.Raft.Common
  ( Node (..),
    TLSConfig (..),
    Protobuf (..),
    Streams,
    withServer,
    withPeers,
    serve,
    serveRequests,
    respond,
    sendLoop,
    deliverTo,
    anonymousNode,
    enqueue,
    enqueueSnapshot,
  )
where

import Control.Concurrent (myThreadId, threadDelay, throwTo)
import Control.Concurrent.Async (async, cancel, race_)
import Control.Concurrent.MVar (modifyMVar, newMVar, readMVar)
import Control.Concurrent.STM
  ( STM,
    TBQueue,
    TVar,
    atomically,
    flushTBQueue,
    isFullTBQueue,
    modifyTVar',
    newTBQueueIO,
    peekTBQueue,
    readTBQueue,
    readTVar,
    retry,
    tryReadTBQueue,
    writeTBQueue,
  )
import Control.Exception
  ( Handler (Handler),
    SomeAsyncException,
    SomeException,
    catches,
    evaluate,
    finally,
    fromException,
    handleJust,
    throwIO,
    tryJust,
  )
import Control.Monad (forever, unless, void, when)
import Data.ByteString (StrictByteString)
import Data.ByteString.Lazy qualified as Lazy
import Data.Foldable (traverse_)
import Data.Functor ((<&>))
import Data.List.NonEmpty (NonEmpty, nonEmpty)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust)
import Data.Word (Word16)
import Distributed.Consensus.Raft (Nonce (..))
import GHC.Generics (Generic)
import GHC.TypeLits (KnownSymbol)
import Network.GRPC.Client
  ( Address (..),
    ConnParams (..),
    Connection,
    Server (ServerSecure),
    ServerValidation (ValidateServer),
    certStoreFromPath,
    exponentialBackoff,
    recvOutput,
    sendNextInput,
    withConnection,
    withRPC,
  )
import Network.GRPC.Client qualified as Client (Call)
import Network.GRPC.Common
  ( Default (def),
    NoMetadata,
    Proxy (Proxy),
    RequestMetadata,
    ResponseInitialMetadata,
    ResponseTrailingMetadata,
    SslKeyLog (SslKeyLogNone),
    StreamElem (..),
  )
import Network.GRPC.Common.Binary (RawRpc)
import Network.GRPC.Server
  ( Call,
    ClientDisconnected,
    ContentType (ContentTypeOverride),
    HandlerTerminated,
    RequestHandler,
    ServerParams (..),
    SomeRpcHandler,
    mkGrpcServer,
    mkRpcHandler,
    recvInput,
    sendNextOutput,
    someRpcHandler,
  )
import Network.GRPC.Server.Run (SecureConfig (..), ServerConfig (..), forkServer, getServerSocket)

-- | Identifies a participant in a Raft-based system; either a client, administrator,
-- or any cluster member.
data Node = Node
  { nHost :: !String,
    nPort :: !Word16
  }
  deriving (Eq, Ord, Show, Generic)

-- | Paths to the TLS configuration files you need to encrypt network traffic.
--
-- Note that you can use @openssl@ to generate credentials.
data TLSConfig = TLSConfig
  { -- | Certificate presented by this node.
    tcCertificate :: FilePath,
    -- | Private key
    tcPrivateKey :: FilePath,
    -- | Certificates which peers' certificates must chain to.
    tcTrusted :: FilePath
  }

-- | Encoding of a message as Protobuf, using the schema of your choice.
--
-- Instances for this cannot be provided for you because Protobuf definitions do not
-- compose, the same way that Haskell typeclasses do.
--
-- === Writing an instance
--
-- In practice, you will write a @.proto@ file, generate Haskell code from it (with
-- [proto-lens](https://hackage.haskell.org/package/proto-lens)), and convert between
-- the generated types and the types of @raft-consensus@. An instance then only wires those together:
--
-- > instance Protobuf (ClientRequest Entry Node) where
-- >   encodeProtobuf = Data.ProtoLens.encodeMessage . clientRequestToProto
-- >   decodeProtobuf = Data.ProtoLens.decodeMessage >=> clientRequestFromProto
--
-- where @clientRequestToProto@ and @clientRequestFromProto@ are conversions you write.
--
-- The following is a self-contained illustration of the contract, with a
-- message that has a single @uint32@ field, small enough to encode by hand:
--
-- > message Ping { uint32 n = 1; }
--
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Word (Word8)
-- >>> newtype Ping = Ping Word8 deriving (Eq, Show)
-- >>> :{
-- instance Protobuf Ping where
--   -- Field 1, wire type 0 (varint), then a one-byte varint
--   encodeProtobuf (Ping n) = BS.pack [0x08, n]
--   decodeProtobuf bytes = case BS.unpack bytes of
--     [0x08, n] | n < 0x80 -> Right (Ping n)
--     _ -> Left "malformed Ping"
-- :}
--
-- >>> decodeProtobuf (encodeProtobuf (Ping 42)) :: Either String Ping
-- Right (Ping 42)
class Protobuf msg where
  encodeProtobuf :: msg -> StrictByteString
  decodeProtobuf :: StrictByteString -> Either String msg

type Streams resp = TVar (Map Node (TBQueue resp))

anonymousNode :: Nonce -> Node
anonymousNode (Nonce hi lo) = Node {nHost = "anonymous-" <> show hi <> "-" <> show lo, nPort = 0}

type instance RequestMetadata (RawRpc "raft" meth) = NoMetadata

type instance ResponseInitialMetadata (RawRpc "raft" meth) = NoMetadata

type instance ResponseTrailingMetadata (RawRpc "raft" meth) = NoMetadata

serve :: forall meth msg. (KnownSymbol meth, Protobuf msg) => (msg -> STM ()) -> SomeRpcHandler IO
serve deliver = someRpcHandler $ mkRpcHandler @(RawRpc "raft" meth) (receiveLoop deliver)

serveRequests ::
  forall meth req resp.
  (KnownSymbol meth, Protobuf req) =>
  Streams resp ->
  (NonEmpty resp -> [StrictByteString]) ->
  (req -> Node) ->
  (req -> STM ()) ->
  SomeRpcHandler IO
serveRequests streams encode originator deliver = someRpcHandler $ mkRpcHandler @(RawRpc "raft" meth) $ \call -> do
  -- TODO: configurable?
  outbox <- newTBQueueIO 1024
  let register req = modifyTVar' streams (Map.insert (originator req) outbox) >> deliver req
      sendResponses = forever $ do
        responses <- atomically $ flushTBQueue outbox <&> nonEmpty >>= maybe retry pure
        traverse_ (sendNextOutput call . Lazy.fromStrict) (encode responses)
  (receiveLoop register call `race_` sendResponses)
    `finally` atomically (modifyTVar' streams (Map.filter (/= outbox)))

receiveLoop :: (Protobuf msg) => (msg -> STM ()) -> Call (RawRpc "raft" meth) -> IO ()
receiveLoop deliver call = go
  where
    go =
      recvInput call >>= \case
        StreamElem msg -> deliverTo deliver (Lazy.toStrict msg) >> go
        FinalElem msg _ -> deliverTo deliver (Lazy.toStrict msg)
        NoMoreElems _ -> pure ()

deliverTo :: (Protobuf msg) => (msg -> STM ()) -> StrictByteString -> IO ()
deliverTo deliver = either (throwIO . userError) (atomically . deliver) . decodeProtobuf

respond :: Streams resp -> Node -> resp -> IO ()
respond streams to msg = atomically $ readTVar streams >>= traverse_ (`dropOldest` msg) . Map.lookup to

withServer :: TLSConfig -> Node -> [SomeRpcHandler IO] -> IO a -> IO a
withServer tls Node {nHost, nPort} handlers k = do
  server <- mkGrpcServer def {serverContentType = Just contentType, serverTopLevel = quietTopLevel} handlers
  forkServer def config server $ \running -> do
    _ <- atomically $ getServerSocket running
    k
  where
    config =
      ServerConfig
        { serverInsecure = Nothing,
          serverSecure =
            Just
              SecureConfig
                { secureHost = nHost,
                  securePort = fromIntegral nPort,
                  securePubCert = tcCertificate tls,
                  secureChainCerts = [],
                  securePrivKey = tcPrivateKey tls,
                  secureSslKeyLog = SslKeyLogNone
                }
        }

    quietTopLevel :: RequestHandler () -> RequestHandler ()
    quietTopLevel h = serverTopLevel def $ \unmask req resp ->
      h unmask req resp
        `catches` [ Handler (\(_ :: ClientDisconnected) -> pure ()),
                    Handler (\(_ :: HandlerTerminated) -> pure ())
                  ]

contentType :: ContentType
contentType = ContentTypeOverride "application/grpc+proto"

enqueue :: (Protobuf msg) => TBQueue StrictByteString -> msg -> IO ()
enqueue = enqueueWith dropOldest

enqueueSnapshot :: (Protobuf msg) => TBQueue StrictByteString -> msg -> IO ()
enqueueSnapshot = enqueueWith $ \queue bytes -> do
  full <- isFullTBQueue queue
  unless full $ writeTBQueue queue bytes

dropOldest :: TBQueue a -> a -> STM ()
dropOldest queue x = do
  full <- isFullTBQueue queue
  when full $ void $ tryReadTBQueue queue
  writeTBQueue queue x

enqueueWith :: (Protobuf msg) => (TBQueue StrictByteString -> StrictByteString -> STM ()) -> TBQueue StrictByteString -> msg -> IO ()
enqueueWith write queue msg = do
  bytes <- evaluate $ encodeProtobuf msg
  atomically $ write queue bytes

withPeers :: FilePath -> IO lanes -> (lanes -> Connection -> IO ()) -> ((Node -> IO lanes) -> IO a) -> IO a
withPeers trusted newLanes run k = do
  peers <- newMVar mempty
  owner <- myThreadId
  let peerAt node = modifyMVar peers $ \known -> case Map.lookup node known of
        Just (lanes, _) -> pure (known, lanes)
        Nothing -> do
          lanes <- newLanes
          -- Connections are created by whichever thread first sends to a node, so a failure is thrown to
          -- the thread running the transport instead, which is not otherwise watching them.
          connection <- async $ handleJust synchronous (throwTo owner) $ withConnection params (server node) (run lanes)
          pure (Map.insert node (lanes, connection) known, lanes)
  k peerAt `finally` (readMVar peers >>= mapM_ (cancel . snd))
  where
    server Node {nHost, nPort} =
      ServerSecure
        (ValidateServer $ certStoreFromPath trusted)
        SslKeyLogNone
        Address {addressHost = nHost, addressPort = fromIntegral nPort, addressAuthority = Nothing}
    params =
      def
        { connReconnectPolicy = exponentialBackoff threadDelay 1 (0.1, 1) maxBound,
          connContentType = Just contentType
        }

synchronous :: SomeException -> Maybe SomeException
synchronous e = if isJust (fromException @SomeAsyncException e) then Nothing else Just e

sendLoop :: forall meth. (KnownSymbol meth) => Connection -> Bool -> TBQueue StrictByteString -> Maybe (StrictByteString -> IO ()) -> IO ()
sendLoop conn keepUntilSent queue onResponse = forever $ do
  atomically $ void $ peekTBQueue queue
  _ <- tryJust synchronous $
    withRPC conn def (Proxy @(RawRpc "raft" meth)) $ \call -> do
      let sendMessages = forever $ do
            msg <- atomically $ if keepUntilSent then peekTBQueue queue else readTBQueue queue
            sendNextInput call (Lazy.fromStrict msg)
            when keepUntilSent $ void $ atomically $ readTBQueue queue
      case onResponse of
        Nothing -> sendMessages
        Just deliver -> sendMessages `race_` receiveResponses deliver call
  when keepUntilSent $ void $ atomically $ tryReadTBQueue queue
  -- TODO: configurable delay
  threadDelay 100_000

receiveResponses :: (StrictByteString -> IO ()) -> Client.Call (RawRpc "raft" meth) -> IO ()
receiveResponses deliver call = go
  where
    go =
      recvOutput call >>= \case
        StreamElem msg -> deliver (Lazy.toStrict msg) >> go
        FinalElem msg _ -> deliver (Lazy.toStrict msg)
        NoMoreElems _ -> pure ()
