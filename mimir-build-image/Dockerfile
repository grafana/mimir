# SPDX-License-Identifier: AGPL-3.0-only
# Provenance-includes-location: https://github.com/cortexproject/cortex/build-image/Dockerfile
# Provenance-includes-license: Apache-2.0
# Provenance-includes-copyright: The Cortex Authors.

FROM golang:1.27.3-trixie@sha256:af1bfc2614ebb1dbd31af514b78740fd678850e76498762b425ecee4c5c6ea80 AS go-base
ARG goproxyValue
ENV GOPROXY=${goproxyValue}
# Override toolchain directive in go.mod, to ensure the image's Go version is used.
# Be aware that the official Go Dockerfiles already do this, but let's be explicit.
# https://github.com/docker-library/golang/issues/472
ENV GOTOOLCHAIN=local

FROM go-base AS rebuilt-tools
RUN apt-get update && apt-get install -y --no-install-recommends libgpgme-dev libassuan-dev libbtrfs-dev pkg-config && rm -rf /var/lib/apt/lists/*
ENV GOBIN=/out

# renovate: datasource=github-releases depName=mvdan/sh
ENV SHFMT_VERSION=v3.15.0
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install mvdan.cc/sh/v3/cmd/shfmt@${SHFMT_VERSION}

# renovate: datasource=github-releases depName=grafana/tanka
ENV TANKA_VERSION=v0.37.5
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install -ldflags="-X github.com/grafana/tanka/pkg/tanka.CurrentVersion=${TANKA_VERSION}" github.com/grafana/tanka/cmd/tk@${TANKA_VERSION}

# renovate: datasource=github-releases depName=golangci/golangci-lint
ENV GOLANGCI_LINT_VERSION=v2.14.0
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install -ldflags="-X main.version=${GOLANGCI_LINT_VERSION#v}" github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_LINT_VERSION}

# renovate: datasource=custom.gvisor-go depName=gvisor.dev/gvisor
ENV CHECKLOCKS_VERSION=v0.0.0-20261112062828-1ac1e607b563
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install gvisor.dev/gvisor/tools/checklocks/cmd/checklocks@${CHECKLOCKS_VERSION}

# renovate: datasource=github-releases depName=helm/helm
ENV HELM_VERSION=v4.2.3
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install -ldflags="-X helm.sh/helm/v4/internal/version.version=${HELM_VERSION} -X helm.sh/helm/v4/internal/version.metadata=" helm.sh/helm/v4/cmd/helm@${HELM_VERSION}

# renovate: datasource=go depName=sigs.k8s.io/kustomize/kustomize/v5
ENV KUSTOMIZE_VERSION=v5.4.3
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go install -ldflags="-X sigs.k8s.io/kustomize/api/provenance.version=kustomize/${KUSTOMIZE_VERSION}" sigs.k8s.io/kustomize/kustomize/v5@${KUSTOMIZE_VERSION}

# renovate: datasource=github-releases depName=containers/skopeo
ENV SKOPEO_VERSION=v1.22.2
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go install github.com/containers/skopeo/cmd/skopeo@${SKOPEO_VERSION}

FROM quay.io/skopeo/stable:v1.22.2-immutable@sha256:4a16d57b37617a04b3d643079a477a2848efe892dffcdf0ce56df4262b65f810 AS skopeo
FROM go-base

RUN apt-get update && \
    apt-get install -y \
      bc \
      curl \
      python3-requests \
      python3-yaml \
      file \
      jq \
      zip \
      unzip \
      zstd \
      protobuf-compiler \
      libprotobuf-dev \
      shellcheck \
      libpcap-dev \
      # Dependencies required to run Skopeo.
      libgpgme11t64 libbtrfs0t64 libassuan9 libsubid5 \
      # Pull the trixie-security fix for CVE-2026-111497.
      # Can be dropped once the golang base image ships libbrotli1 >= 1.1.0-2+deb13u1.
      libbrotli1 \
    && \
    # Verify that libbrotli1 >= 1.1.0-2+deb13u1
    dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libbrotli1)" ge 1.1.0-2+deb13u1 && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

COPY go.mod go.sum /tools/
RUN \
  cd /tools && \
	go install tool && \
	rm -rf /go/pkg /go/src /root/.cache /tools/go.mod /tools/go.sum

COPY --from=rebuilt-tools /out/ /usr/bin/

ARG TARGETARCH
RUN set -eu; \
    rtk_version=v0.3.1; \
    case "$TARGETARCH" in \
      amd64) rtk_sha256=54d04f3b05e49a3707d0248868193e352b75e6deeba7cce4992bd2f2d0f0452e ;; \
      arm64) rtk_sha256=3f20fdec8c8d793ff153298c091c0de6e2b9f7f5fd5d51f5ba5b08b2fedd449c ;; \
      *) echo "Unsupported Rustanka architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    glibc_version=$(getconf GNU_LIBC_VERSION); \
    rtk_release_url="https://github.com/grafana/rustanka/releases/download/${rtk_version}"; \
    curl --fail --silent --show-error --location --retry 3 \
      "${rtk_release_url}/rustanka-linux-glibc${glibc_version#glibc }-${TARGETARCH}" \
      --output /tmp/rtk || \
    curl --fail --silent --show-error --location --retry 3 \
      "${rtk_release_url}/rustanka-linux-${TARGETARCH}" \
      --output /tmp/rtk; \
    printf '%s  %s\n' "$rtk_sha256" /tmp/rtk | sha256sum --check --strict; \
    install -m 0755 /tmp/rtk /usr/bin/rtk; \
    rm /tmp/rtk; \
    rtk --version

COPY --from=skopeo /etc/containers /etc/containers
COPY --from=skopeo /usr/share/containers /usr/share/containers
COPY --from=skopeo /var/lib/containers /var/lib/containers

COPY build.sh /
ENV GOCACHE=/go/cache
ENTRYPOINT ["/build.sh"]

ARG revision
LABEL org.opencontainers.image.title="mimir-build-image" \
      org.opencontainers.image.source="https://github.com/grafana/mimir/tree/main/mimir-build-image" \
      org.opencontainers.image.revision="${revision}"
