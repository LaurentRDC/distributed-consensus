{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}

module Distributed.Consensus.Raft.Domain.Client
  ( SessionId (..),
    SequenceNum,
    ClientRequestId (..),
    clientRequestSequenceNum,
    clientRequestSessionId,
    ClientRequest,
    ClientOperation (..),
    ClientResponse,
  )
where

import Data.Binary (Binary)
import Distributed.Consensus.Raft.Domain (LogIndex, Nonce, SequenceNum, SessionId (..))
import Distributed.Consensus.Raft.Messaging (Request (..), Response (..))
import GHC.Generics (Generic)

-- | Client-sourced request ID. This allows to correlate multiple client
-- side-responses.
data ClientRequestId
  = ClientRequestId
      !SessionId
      !SequenceNum
  | -- | To register for a session
    ClientRegistrationId !Nonce
  deriving stock (Generic, Eq, Ord, Show)

instance Binary ClientRequestId

clientRequestSequenceNum :: ClientRequestId -> Maybe SequenceNum
clientRequestSequenceNum (ClientRequestId _ seqNum) = Just seqNum
clientRequestSequenceNum (ClientRegistrationId _) = Nothing

clientRequestSessionId :: ClientRequestId -> Maybe SessionId
clientRequestSessionId (ClientRequestId sessId _) = Just sessId
clientRequestSessionId (ClientRegistrationId _) = Nothing

data ClientOperation entry monitor
  = -- | A command to be applied to the Raft log
    Apply !entry
  | -- | Registering a monitor to notify once on state changes
    Notify
      !monitor
      -- | Last LogIndex for which the monitor is known to have run, which
      -- allows for gapless replays in case of a leadership change
      !(Maybe LogIndex)
  | -- | Registering a monitor to stream back state changes
    Watch
      !monitor
      -- | Last LogIndex for which the monitor is known to have run, which
      -- allows for gapless replays in case of a leadership change
      !(Maybe LogIndex)
  deriving stock (Eq, Show, Ord, Generic)

instance (Binary entry, Binary monitor) => Binary (ClientOperation entry monitor)

type ClientRequest entry monitor node =
  Request
    ClientRequestId
    node
    (ClientOperation entry monitor)

type ClientResponse node result = Response ClientRequestId node result
