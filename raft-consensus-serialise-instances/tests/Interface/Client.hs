module Interface.Client
  ( implementation,
  )
where

import Codec.Serialise (deserialise, serialise)
import qualified Data.ByteString.Lazy as BSL
import Data.Functor ((<&>))
import Distributed.Consensus.Raft.Client (ClientImplementation (..), randomSessionId)
import Interface.Server (CounterOp, Node, Result)

implementation :: ClientImplementation CounterOp Node Result IO
implementation =
  ClientImplementation
    { sendClientRequest = \_ -> BSL.putStr . serialise,
      receiveClientResponse = BSL.getContents <&> deserialise,
      generateClientSessionId = randomSessionId
    }
