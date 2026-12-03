# SPDX-License-Identifier: AGPL-3.0-only
# The image of one shard. scripts/image.sh builds it from a context that it assembles from
# scripts/build.sh's output: the shard's compressed test binaries and manifest, the symbol tables,
# the source tree the tests run in, the driver and its test commands.
FROM debian:trixie-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq less procps zstd \
    && rm -rf /var/lib/apt/lists/*

COPY symbols/ /symbols/
ADD src.tar /src/
COPY tests/ /tests/
COPY driver /usr/local/bin/driver
COPY first_start_workload serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*

CMD ["/usr/local/bin/driver"]
