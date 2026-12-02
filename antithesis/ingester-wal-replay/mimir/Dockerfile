# syntax=docker/dockerfile:1
# SPDX-License-Identifier: AGPL-3.0-only
#
# Mimir and the ingester supervisor for the ingester-wal-replay workload, built from the repository
# root for linux/amd64 with Antithesis instrumentation. The build stage runs on the build platform
# and cross-compiles with cgo, which the instrumentation needs.
FROM --platform=$BUILDPLATFORM golang:1-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross \
    && rm -rf /var/lib/apt/lists/*
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@v0.9.0

WORKDIR /src
COPY go.mod go.sum ./
COPY vendor vendor
COPY cmd/mimir cmd/mimir
COPY pkg pkg
# Mimir vendors the SDK without the instrumentation package that the toolexec links in. Vendor it
# from the SDK version that Mimir pins, so that it's compiled with the rest of the vendored SDK.
RUN dir=$(cd /tmp && go mod download -json github.com/antithesishq/antithesis-sdk-go@v0.9.0-default-no-op | sed -n 's/.*"Dir": "\(.*\)".*/\1/p') \
    && cp -r "$dir/instrumentation" vendor/github.com/antithesishq/antithesis-sdk-go/ \
    && chmod -R u+w vendor/github.com/antithesishq/antithesis-sdk-go/instrumentation \
    && sed -i 's|^github.com/antithesishq/antithesis-sdk-go/internal/json$|&\ngithub.com/antithesishq/antithesis-sdk-go/instrumentation|' vendor/modules.txt \
    && grep -q '^github.com/antithesishq/antithesis-sdk-go/instrumentation$' vendor/modules.txt
ENV CGO_ENABLED=1 GOOS=linux GOARCH=amd64 CC=x86_64-linux-gnu-gcc
# Coverage and assertion catalogs for the ingester, the ingest storage consumer and the TSDB.
RUN --mount=type=cache,id=walrp-mimir-gocache-v2,target=/root/.cache/go-build \
    GOFLAGS=-tags=netgo,stringlabels,enable_antithesis_sdk \
    ANTITHESIS_INSTRUMENT=github.com/grafana/mimir/pkg/ingester,github.com/grafana/mimir/pkg/storage/ingest,github.com/grafana/mimir/pkg/storage/tsdb,github.com/prometheus/prometheus/tsdb \
    go build -mod=vendor -toolexec=antithesis-go-toolexec -o /out/mimir ./cmd/mimir

COPY antithesis/ingester-wal-replay/go.mod antithesis/ingester-wal-replay/go.sum antithesis/ingester-wal-replay/
COPY antithesis/ingester-wal-replay/mimir/supervisor antithesis/ingester-wal-replay/mimir/supervisor
RUN --mount=type=cache,id=walrp-supervisor-gocache,target=/root/.cache/go-build \
    cd antithesis/ingester-wal-replay && go build -toolexec=antithesis-go-toolexec -o /out/supervisor ./mimir/supervisor

RUN for b in mimir supervisor; do \
      n=$(go tool nm /out/$b | grep -c 'voidstarHandler).init_coverage'); \
      echo "$b: $n instrumented modules"; [ "$n" -gt 0 ] || exit 1; \
    done

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/mimir /out/supervisor /usr/local/bin/
COPY --from=build /symbols /symbols
COPY antithesis/ingester-wal-replay/mimir/mimir.yaml antithesis/ingester-wal-replay/mimir/runtime.yaml /etc/mimir/
RUN mkdir -p /data /blocks
ENTRYPOINT ["/usr/local/bin/supervisor", "--"]
CMD ["/usr/local/bin/mimir", "-config.file=/etc/mimir/mimir.yaml", "-target=ingester"]
