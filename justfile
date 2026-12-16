format:
    # git ls-files might not return new Haskell files, so I
    # prefer to use 'find'.
    #
    # The 'find' command starts by "don't list the directory dist-newstyle"
    # (-type d -name dist-newstyle -prune)
    # but otherwise (-o) print files with names like *.hs
    # (-type f -name ... -print)
    ormolu --mode inplace $(find . -type d -name dist-newstyle -prune -o -type f -name "*.hs" -print)

lint:
    hlint .

build target='all':
    cabal build {{target}}

test target='all':
    cabal test {{target}}


[doc('Run doctest on a given library')]
doctest package='':
    # We ignore the project because not all versions of 'doctest' support RTS opts
    cabal repl "{{package}}:lib:{{package}}" --with-compiler=doctest --repl-options=-w

pre-commit: format lint

gen-docs:
    cabal haddock --haddock-for-hackage all


# Download the Github Actions artifacts associated with the current HEAD
[group('release')]
download-artifacts:
    #!/bin/sh
    set -eu

    run_id=$(gh run list \
        --branch master \
        --commit "$(git rev-parse HEAD)" \
        --limit 1 \
        --json databaseId \
        --jq '.[0].databaseId // empty')

    if [ -z "$run_id" ]; then
        echo "No GitHub Actions run found for HEAD on master" >&2
        exit 1
    fi

    gh run download "$run_id" \
        -D artifacts

# Release a specific package, uploading it to Hackage along with its documentation
[group('release')]
release package: download-artifacts
    #!/bin/sh
    set -eu

    # Using 'find' instead of 'ls' to get absolute filepaths.
    #
    # Note the grep pattern includes the start of the version number (which is always a digit)
    # so 'just release raft-consensus' doesn't match 'raft-consensus-wal', for example
    dist_artifact=$(find "$PWD/artifacts/Linux-release-artifact/" | grep '{{package}}-[[:digit:]]')
    doc_artifact=$(find "$PWD/artifacts/haddock-artifact/" | grep '{{package}}-[[:digit:]]')

    cabal upload --publish dist_artifact
    cabal upload --publish --documentation doc_artifact
    

[group('example: distfs')]
distfs-servers n="5" keep-state="false":
    ./examples/distributed-filesystem/run-servers.sh {{n}} {{ if keep-state == "true" { "--keep-state" } else { "" } }}

[group('example: distfs')]
distfs-client *args:
    cabal -v0 run distfs-client -- {{args}}

[group('example: dstm')]
dstm-bank n="5":
    ./examples/distributed-stm/run-servers.sh {{n}}

[group('example: dseq')]
dseq-servers n="5" keep-state="false":
    ./examples/distributed-sequencer/run-servers.sh {{n}} {{ if keep-state == "true" { "--keep-state" } else { "" } }}

[group('example: dseq')]
dseq-client *args:
    cabal -v0 run dseq-client -- {{args}}

jepsen_compose := "docker compose --file jepsen-testing/docker-compose.yml"

# Run the Jepsen test on cluster, e.g. `just jepsen --time-limit 120`
[group('jepsen')]
[positional-arguments]
jepsen *args:
    #!/bin/sh
    set -eu
    {{jepsen_compose}} build

    trap '{{just_executable()}} --justfile "{{justfile()}}" jepsen-chown jepsen-clean > /dev/null 2>&1 || true' EXIT
    {{jepsen_compose}} run --rm control test \
        --nodes n1,n2,n3,n4,n5 \
        --username root \
        --ssh-private-key /keys/id_ed25519 \
        --time-limit 60 \
        "$@"

[group('jepsen')]
jepsen-chown:
    {{jepsen_compose}} run --rm --no-deps --entrypoint chown control -R "$(id -u):$(id -g)" /jepsen/store

[group('jepsen')]
jepsen-clean:
    {{jepsen_compose}} down --volumes --remove-orphans
