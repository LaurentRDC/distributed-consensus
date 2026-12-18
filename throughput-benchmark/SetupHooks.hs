module SetupHooks (setupHooks) where

import Data.ProtoLens.SetupHooks (SetupHooks, protoLensSetupHooks)

setupHooks :: SetupHooks
setupHooks = protoLensSetupHooks "proto"
