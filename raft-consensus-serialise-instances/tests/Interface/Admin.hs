module Interface.Admin
  ( implementation,
  )
where

import Codec.Serialise (deserialise, serialise)
import qualified Data.ByteString.Lazy as BSL
import Data.Functor ((<&>))
import Distributed.Consensus.Raft.Admin (AdminImplementation (..), defaultRetryPolicy, randomNonce)
import Interface.Server (Node)

implementation :: AdminImplementation Node IO
implementation =
  AdminImplementation
    { sendAdminRequest = \_ -> BSL.putStr . serialise,
      receiveAdminResponse = BSL.getContents <&> deserialise,
      generateAdminNonce = randomNonce,
      adminRetryPolicy = defaultRetryPolicy
    }
