{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}

module Distributed.Consensus.Raft.Messaging.Outbox
  ( Outbox,

    -- * Lifecycle
    newOutbox,
    close,
    cancel,

    -- * Enqueuing
    Outgoing (..),
    enqueue,
  )
where

import Control.Concurrent.Class.MonadSTM (MonadSTM, atomically, flushTQueue, retry, writeTQueue)
import Control.Concurrent.Class.MonadSTM.TQueue (TQueue, newTQueueIO)
import Control.Monad (when)
import Control.Monad.Class.MonadAsync (Async, MonadAsync, async, link)
import qualified Control.Monad.Class.MonadAsync as Async
import Control.Monad.Class.MonadFork (MonadFork, labelThisThread)
import Control.Monad.Class.MonadThrow (MonadMask)
import Data.Maybe (catMaybes, isNothing)
import Distributed.Consensus.Raft.Domain.Admin (AdminResponse)
import Distributed.Consensus.Raft.Domain.Client (ClientResponse)
import Distributed.Consensus.Raft.Implementation (Implementation (..), Networking (..), RPC, RPCResult)

data Outgoing entry node result state
  = OutRPC (RPC entry node result state)
  | OutRPCResult (RPCResult node result)
  | OutClientResponse (ClientResponse node result)
  | OutAdminResponse (AdminResponse node)
  deriving (Eq)

-- | An 'Outbox' is a thread responsible for communicating with a peer.
-- The outbox invokes actual networking primitives.
--
-- The main loop enqueues messages to the outbox, which prevent
-- continuously switching tread contexts and unlocking throughput under load.
data Outbox entry node result state m = Outbox
  { oQueue :: TQueue m (Maybe (Outgoing entry node result state)),
    oAsync :: Async m ()
  }

newOutbox ::
  ( MonadAsync m,
    MonadFork m,
    MonadMask m
  ) =>
  Implementation entry monitor node result state m ->
  node ->
  m (Outbox entry node result state m)
newOutbox impl node = do
  labelThisThread "outbox"
  queue <- newTQueueIO

  let loop = do
        -- We process messages in batches because the
        -- transport layer may decide to batch sending messages
        -- as well
        messages <- atomically $ do
          flushTQueue queue >>= \case
            [] -> retry
            xs -> pure xs

        -- Seeing 'Nothing' means it's time to
        -- close the outbox thread
        let (toSend, rest) = break isNothing messages
        mapM_ send (catMaybes toSend)
        when (null rest) loop

  tid <- async loop

  link tid

  pure (Outbox queue tid)
  where
    send = \case
      OutRPC rpc -> impl.networking.sendRPC node rpc
      OutRPCResult result -> impl.networking.sendRPCResult node result
      OutClientResponse response -> impl.networking.sendClientResponse node response
      OutAdminResponse response -> impl.networking.sendAdminResponse node response

enqueue :: (MonadSTM m) => Outgoing entry node result state -> Outbox entry node result state m -> m ()
enqueue m o =
  atomically $
    writeTQueue o.oQueue (Just m)

-- | Enqueue a tag to flush remaining messages and close the outbox.
--
-- If you need to close /right now/ (e.g. server stopping), then
-- use 'cancel'
close :: (MonadAsync m) => Outbox entry node result state m -> m ()
close outbox = atomically $ writeTQueue outbox.oQueue Nothing

-- | Forcibly stop the outbox from processing messages
cancel :: (MonadAsync m) => Outbox entry node result state m -> m ()
cancel = Async.cancel . oAsync
