# distributed-consensus

This project is dedicated to the implementation of distributed consensus protocols, most importantly Raft, in Haskell, with built-in support for deterministic simulation testing. The goal is to achieve feature-parity with other ecosystems (e.g. Go's), but with Haskell's advantages such as strong type-safety and excellent support for concurrency.

This repository contains a few packages that all play well together:

* `raft-consensus` : a Haskell implementation of the Raft consensus protocol, generic over networking and persistence;
* `wal`: a Haskell implementation of write-ahead logs;
* `linearizable`: linearizability-checker used in the `raft-consensus` test suite.

as well as adapter packages meant to get you started quickly:

* `raft-consensus-wal`: an adapter package to use `raft-consensus` with a persistence layer powered by the write-ahead log of `wal`;
* `raft-consensus-distributed-process`: an adapter package to use `raft-consensus` in the context of Cloud Haskell's `distributed-process` library;
* `raft-consensus-grapesy`: an adapter package to use `raft-consensus` to provide networking via gRPC, in the context of the `grapesy` library;
* `raft-consensus-serialise-instances`: `Serialise` instances, from the `serialise` package, for the types of `raft-consensus`. This is useful if you want the wire format for your cluster to be based on Concise Binary Object Representation (CBOR).

| Package                              | Latest release                                                                                                                                                |
|--------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `raft-consensus`                     | [![Release](https://img.shields.io/hackage/v/raft-consensus.svg)](https://hackage.haskell.org/package/raft-consensus)                                         |
| `wal`                                | [![Release](https://img.shields.io/hackage/v/wal.svg)](https://hackage.haskell.org/package/wal)                                                               |
| `linearizable`                       | [![Release](https://img.shields.io/hackage/v/linearizable.svg)](https://hackage.haskell.org/package/linearizable)                                             |
| `raft-consensus-wal`                 | [![Release](https://img.shields.io/hackage/v/raft-consensus-wal.svg)](https://hackage.haskell.org/package/raft-consensus-wal)                                 |
| `raft-consensus-distributed-process` | [![Release](https://img.shields.io/hackage/v/raft-consensus-distributed-process.svg)](https://hackage.haskell.org/package/raft-consensus-distributed-process) |
| `raft-consensus-grapesy`             | [![Release](https://img.shields.io/hackage/v/raft-consensus-grapesy.svg)](https://hackage.haskell.org/package/raft-consensus-grapesy)                         |
| `raft-consensus-serialise-instances` | [![Release](https://img.shields.io/hackage/v/raft-consensus-serialise-instances.svg)](https://hackage.haskell.org/package/raft-consensus-serialise-instances) |

## Examples

The `/examples` directory contains example programs that use the packages developed here. Again, see `just --list` for examples you can run.

Do you want to contribute an example? Great! See the contributing guide below.

## Testing

Don't trust software. Trust distributed systems software even less!

Two types of testing are used in this project to ensure system integrity in the face of calamity:

* Deterministic simulation testing, especially for the `raft-consensus` logic
* Black-box fault-injection testing via the excellent suite of tools over at [Jepsen](https://github.com/jepsen-io)

## Development

This project can be built with [`cabal`](https://www.haskell.org/cabal/):

```sh
$ cabal build all
```

and tests can be run with:

```sh
$ cabal test all
```

For your convenience, `just` can be used to perform various development-related commands. See `just --list`.

### Doctesting

To run doctests, `doctest` needs to be built while also supporting runtime-system options. This requires the following command:

```sh
$ cabal install --ignore-project --ghc-options=-rtsopts --overwrite-policy=always doctest
```

## Contributing

Contributions are very welcome!

In general, all pieces of work are linked to an issue from the [issue tracker](https://github.com/LaurentRDC/distributed-consensus/issues). Feel free to file new issues, or to address existing issues. In doubt, do not hesitate to get in contact with me!

Before opening a pull request, there are two requirements:

* Run `cabal test all` locally to ensure all tests pass;
* Run `just pre-commit`, which runs a linter and formatting.

You can use a large language model to assist you in writing patches to this project, although please try to ensure the patch is reviewable by a human (me!).
