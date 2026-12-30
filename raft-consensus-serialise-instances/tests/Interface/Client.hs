module Interface.Client
  ( implementation,
  )
where

import Codec.Serialise (deserialise, serialise)
import qualified Data.ByteString.Lazy as BSL
import Data.Functor ((<&>))
import Distributed.Consensus.Raft.Client (ClientImplementation (..), defaultHeartbeatInterval, defaultRetryPolicy, randomNonce)
import Interface.Server (CounterOp, MonitorCounter, Node, Result)

implementation :: ClientImplementation CounterOp MonitorCounter Node Result IO
implementation =
  ClientImplementation
    { sendClientRequest = \_ -> BSL.putStr . serialise,
      receiveClientResponse = BSL.getContents <&> deserialise,
      generateClientNonce = randomNonce,
      clientRetryPolicy = defaultRetryPolicy,
      clientHeartbeatInterval = defaultHeartbeatInterval
    }
