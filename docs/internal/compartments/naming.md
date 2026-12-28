# Naming conventions

Compartments and their per-compartment resources are named with a `wc-<id>` / `rc-<id>` suffix, where
`<id>` is the zero-based compartment index.

| Resource                             | Convention            | Example            |
| ------------------------------------ | --------------------- | ------------------ |
| Write compartment                    | `wc-<id>`             | `wc-0`, `wc-1`     |
| Read compartment                     | `rc-<id>`             | `rc-0`, `rc-1`     |
| Distributors of a write compartment  | `distributor-wc-<id>` | `distributor-wc-0` |
| Kafka cluster of a write compartment | `kafka-wc-<id>`       | `kafka-wc-0`       |
| Ingest topic of a read compartment   | `ingest-rc-<id>`      | `ingest-rc-0`      |

A cell that was converted from a cell without compartments keeps the names without a suffix for
compartment 0, so that it continues to use its existing resources. Compartments with an ID of 1 or more
use the names with a suffix. See [Convert a cell to compartments](./convert-classic-cell.md).
