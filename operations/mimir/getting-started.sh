#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only

set -e

# Initialise the Jsonnet project.
mkdir jsonnet-example && cd jsonnet-example
"${TANKA_BIN:-tk}" init --k8s=1.35

# Install Mimir jsonnet.
jb install github.com/grafana/mimir/operations/mimir@main

# Use the provided example.
cp vendor/mimir/mimir-manifests.jsonnet.example environments/default/main.jsonnet

# Generate the YAML manifests.
export PAGER=cat
"${TANKA_BIN:-tk}" show environments/default
