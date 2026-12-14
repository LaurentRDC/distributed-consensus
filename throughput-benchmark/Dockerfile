FROM haskell:9.14-bookworm AS build

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends protobuf-compiler \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .
RUN cabal update \
 && cabal build --project-file=cabal.optimized.project throughput-benchmark:exe:kv-node throughput-benchmark:exe:kv-bench --disable-tests --disable-benchmarks \
 && mkdir -p /out \
 && cp "$(cabal list-bin --project-file=cabal.optimized.project throughput-benchmark:exe:kv-node)" "$(cabal list-bin --project-file=cabal.optimized.project throughput-benchmark:exe:kv-bench)" /out/


FROM debian:bookworm-slim

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends libgmp10 libffi8 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/ /usr/local/bin/
