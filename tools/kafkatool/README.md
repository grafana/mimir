# kafkatool

A command-line tool to inspect and manage the Kafka cluster backing Mimir's [ingest storage](https://grafana.com/docs/mimir/latest/references/architecture/components/ingester/).

Build it with `go build .` in this directory.

Every command needs `--kafka-address` (e.g. `localhost:9092`). For authenticated clusters, also pass `--kafka-sasl-username` and `--kafka-sasl-password`. Run any command with `--help` to see its flags.

## Compartments

With compartments, pass the same templated `--topic`, `--kafka-address` and SASL values as Mimir, and select the compartment with `--read-compartment` (replaces `<read-compartment-id>` in the topic) and `--write-compartment` (replaces `<write-compartment-id>` in the address and SASL flags):

```bash
./kafkatool --kafka-address 'agent-wc-<write-compartment-id>:9092' --write-compartment 1 \
  offsets list --topic 'ingest-rc-<read-compartment-id>' --read-compartment 2
```

Consumer group names aren't resolved: pass `--group` as is. Ingesters use the group `<instance-id>-wc-<write compartment ID>` (for example `ingester-zone-a-rc-1-0-wc-1`) on the Kafka cluster of that write compartment.

## Examples

List topics and a topic's partition leaders:

```bash
./kafkatool --kafka-address localhost:9092 list-topics
./kafkatool --kafka-address localhost:9092 brokers list-leaders-by-partition --topic ingest
```

Inspect and edit consumer group offsets:

```bash
./kafkatool --kafka-address localhost:9092 consumer-group list-offsets --group my-group
./kafkatool --kafka-address localhost:9092 consumer-group commit-offset --group my-group --topic ingest --partition 0 --offset 1234
```

Dump a partition's raw records to a file. Useful for offline analysis:

```bash
./kafkatool --kafka-address localhost:9092 dump export --file ./dump.json --topic ingest --partition 0 --offset 0 --export-max-records 100000
```

Analyze a dump file (these subcommands never contact the broker, `--kafka-address` is just a placeholder):

```bash
./kafkatool --kafka-address localhost:9092 dump --file ./dump.json analyse
./kafkatool --kafka-address localhost:9092 dump --file ./dump.json print --format json
./kafkatool --kafka-address localhost:9092 dump --file ./dump.json find-duplicates
```
