# raft-consensus

Haskell implementation of the Raft consensus protocol, with built-in support for deterministic simulation testing.

This library lets you bring your own pure state machine, persistence layer, and communication layer to implement a fault-tolerant, strongly-consistent, distributed state machine.

Features of the Raft algorithm include:

* Leader election;
* Log replication;
* Log compaction (i.e. snapshotting);
* Membership changes;
* Client request pipelining;
* Read-only query optimizations;
* Automatic client request idempotency;
* Client notifications;
* Streaming state monitors;

The goal is to have feature-parity with industry standard implementations such as [etcd's Raft implementation](https://github.com/etcd-io/raft).

## Development

This library can be built using `cabal`:

```sh
$ cabal build raft-consensus
```

and tests can be run with:

```sh
$ cabal test raft-consensus
```

### Deterministic simulation testing

Cluster properties and client request linearizability are tested under two modes: with, and without, schedule exploration.

In both cases, the cluster's and clients' initial conditions are generated at random by QuickCheck: timeouts, cluster configuration, fault schedules, etc.

Without schedule exploration, a simulated trace is run from these initial conditions. This is relatively fast, and allows to explore the behavior of the system under many initial conditions. You can tweak the number of tests run in this mode using the `quichcheck-tests` option. For example:

```sh
cabal test raft-consensus --test-options='--quickcheck-tests=1000'
```

With schedule exploration, the system is started in randomly-generated conditions. However, whenever the simulation reaches a branching-point, timing-wise, both branches are explored separately as tests. This is much slower, but allows to detect races in the execution of a cluster. You can tweak the number of tests in this mode using the `num-racy-tests` option. For example:

```sh
cabal test raft-consensus --test-options='--num-racy-tests=5'
```

There's also an endurance test, which lets a cluster evolve over a much longer simulated period. This lets the simulator explore the consequences of running for a long time, but only does so for a single seed.

Normally, the default duration is very short. You can set the amount of simulated time using `endurance-seconds`:

```sh
# Simulate 6 hours (21600 seconds) of activity
cabal test raft-consensus --test-options='--endurance-seconds=21600'
```

### Replaying a failure


During the course of development, you may see a test failure for the deterministic simulation test suite:

```sh
$ cabal test raft-consensus
Running 1 test suites...
Test suite raft-consensus-test: RUNNING...
raft-consensus
  Raft
    Property tests
      Cluster properties: FAIL
        <snip>
        Use --quickcheck-replay="(SMGen 6009993106432336185 7272677387067049729,0)" to reproduce.
        <snip>
```

This is great news! You can replay the specific failing scenario using `--quickcheck-replay` in combination with `test-options`:

```sh
$ cabal test raft-consensus --test-options='--quickcheck-replay="(SMGen 6009993106432336185 7272677387067049729,0)"'
```
