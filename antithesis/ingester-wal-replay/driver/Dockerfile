# syntax=docker/dockerfile:1
# SPDX-License-Identifier: AGPL-3.0-only
#
# The driver of the ingester-wal-replay workload, built from antithesis/ingester-wal-replay for
# linux/amd64 with Antithesis instrumentation.
FROM --platform=$BUILDPLATFORM golang:1-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross \
    && rm -rf /var/lib/apt/lists/*
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@v0.9.0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY driver driver
ENV CGO_ENABLED=1 GOOS=linux GOARCH=amd64 CC=x86_64-linux-gnu-gcc
RUN --mount=type=cache,id=walrp-driver-gocache,target=/root/.cache/go-build \
    go build -toolexec=antithesis-go-toolexec -o /out/driver ./driver \
    && n=$(go tool nm /out/driver | grep -c 'voidstarHandler).init_coverage') \
    && echo "driver: $n instrumented modules" && [ "$n" -gt 0 ]

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/driver /usr/local/bin/driver
COPY --from=build /symbols /symbols
COPY driver/first_start_workload driver/serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*
CMD ["/usr/local/bin/driver"]
