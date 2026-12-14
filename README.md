# MemKafka

[![CI](https://github.com/jonas-lomholdt/memkafka/actions/workflows/ci.yml/badge.svg)](https://github.com/jonas-lomholdt/memkafka/actions/workflows/ci.yml)

MemKafka is a fast, single-binary, in-memory Kafka-compatible broker for local development and integration tests. The same process exposes a Confluent-compatible Avro Schema Registry API.

> **Tested clients** include Confluent.Kafka and Schema Registry Avro 2.16.0, Apache Kafka Java 4.4.0, rskafka 0.6.0, franz-go 1.22.4, and Kafbat UI 1.5.1. A separate Confluent.Kafka 2.13.2 suite covers forced topic creation and idempotent delivery.

MemKafka is test infrastructure. By default, all state disappears when the process exits. An [experimental SQLite mode](#try-a-restart-with-sqlite) keeps a short history across deployments using SQLite on a persistent volume.

## Run locally

Use Rust 1.100.1 as pinned in `rust-toolchain.toml`.

```bash
cargo run
```

When both listeners are ready, MemKafka prints one line containing their resolved addresses.

### Try a restart with SQLite

```bash
cargo run -- --storage sqlite --data-dir ./artifacts/preprod \
  --retention-minutes 120 --max-storage-mb 2048
```

Stop and restart with the same directory. One broker owns it at a time. SQLite defaults to 60 minutes and 512 MiB of encoded batches across all topics. Age and size limits apply independently. Allow extra disk space for metadata and the write-ahead log. See the [Kubernetes example](#kubernetes-example-for-persistent-messages) for a persistent volume setup.

## Run in Docker

Run the latest stable release from the public GHCR package:

```bash
docker run --rm -p 9092:9092 -p 8081:8081 \
  ghcr.io/jonas-lomholdt/memkafka:latest
```

For contributor builds from the current checkout, build and run the image locally:

```bash
docker build -t memkafka .
docker run --rm -p 9092:9092 -p 8081:8081 memkafka
```

Main publications first push a commit-addressed development tag named `sha-<full-40-character-commit>`. After the full hosted suite succeeds and `main` is rechecked for freshness, `edge` moves to that image. A registry tag is still a mutable pointer, including a `sha-*` tag; use the published OCI digest, such as `ghcr.io/jonas-lomholdt/memkafka@sha256:<digest>`, when an immutable image identity is required.

Stable releases first push the exact `MAJOR.MINOR.PATCH` tag. Mutable aliases advance monotonically from the complete set of canonical remote release tags: `MAJOR.MINOR` moves only for the highest patch in that minor, `MAJOR` only for the highest version in that major, and `latest` only for the highest stable version overall. For the first release `v0.1.0`, the resulting tags are `0.1.0`, `0.1`, `0`, and `latest`; publishing an older release later cannot move an alias backward.

The MemKafka container package is public, so `docker pull ghcr.io/jonas-lomholdt/memkafka:latest` works without credentials. GitHub does not allow a public package to be made private again; verify package visibility before publishing under a different owner or recreating the package.

The container runs as a non-root user and advertises Kafka at `127.0.0.1:9092` by default. Override the advertised address for Docker Compose or another container network:

```bash
docker run --rm \
  -p 9092:9092 \
  -p 8081:8081 \
  memkafka \
  --kafka-listen 0.0.0.0:9092 \
  --schema-registry-listen 0.0.0.0:8081 \
  --kafka-advertised-address memkafka:9092
```

### Reserve history for a topic

Repeat `--topic-retention TOPIC:MINUTES:MIB` for exact topic names. For example, with `--max-storage-mb 2048 --retention-minutes 120 --topic-retention test-events:240:128`, MemKafka reserves 128 MiB for up to four hours of `test-events`. All other topics share 1,920 MiB for up to two hours. An unused reservation stays reserved. Duplicate names, zero limits or reservations that leave no shared space fail startup.

Under size pressure the largest shared topics lose their oldest whole batches first. Only an explicit reservation isolates a topic from other traffic. An append larger than its entire budget fails. Age cleanup runs on startup and roughly every 15 seconds. Reducing limits can immediately discard older records on restart.

**Compaction is unsupported.** MemKafka keeps repeated keys until whole batches expire. It rejects custom topic settings such as `cleanup.policy=compact`. Avoid using it for consumers that rebuild state from the [latest value per key](https://kafka.apache.org/43/design/design/). SQLite [reuses freed pages](https://www.sqlite.org/lang_vacuum.html), so expiry can leave the database file at its previous size.

Opening a database from the first SQLite prototype upgrades it to format v2. The earlier prototype cannot reopen v2. If you need to roll back, keep a copy of the stopped broker's data directory before upgrading.

### Kubernetes example for persistent messages

This example sets a **2 GiB** total budget and a two-hour default. It reserves 128 MiB for four hours of `test-events`. Replace or remove that example reservation as needed. Replace the image with a build from this branch. Use a storage class that supports [ReadWriteOncePod](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes) and mounts a block disk as a filesystem. Mount the whole data directory so the [SQLite write-ahead log](https://sqlite.org/wal.html) stays with the database.

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: memkafka-data
spec:
  accessModes: [ReadWriteOncePod]
  resources:
    requests:
      storage: 8Gi
---
apiVersion: v1
kind: Service
metadata:
  name: memkafka
spec:
  type: ClusterIP
  selector:
    app: memkafka
  ports:
    - {name: kafka, port: 9092}
    - {name: registry, port: 8081}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: memkafka
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: memkafka
  template:
    metadata:
      labels:
        app: memkafka
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
      containers:
        - name: broker
          image: registry.example.com/memkafka:preprod
          args:
            - --kafka-listen=0.0.0.0:9092
            - --kafka-advertised-address=memkafka:9092
            - --schema-registry-listen=0.0.0.0:8081
            - --storage=sqlite
            - --data-dir=/data
            - --retention-minutes=120
            - --max-storage-mb=2048
            - --topic-retention=test-events:240:128
          volumeMounts:
            - {name: data, mountPath: /data}
          readinessProbe:
            httpGet: {path: /health/ready, port: 8081}
            periodSeconds: 2
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: memkafka-data
```

- **Rollouts** pause traffic. Keep the same claim and one replica. Enable producer acknowledgements and retries long enough for the new pod to start. Consumers rejoin and resume from committed offsets. Uncommitted records can replay.
- **Access** is plaintext and unauthenticated. Restrict both ports to trusted clients using network policy. Same-namespace clients use `memkafka:9092` and `http://memkafka:8081`. Configure UI sign-in separately in the consuming project.
- **Retention** uses broker ingest time, including downtime. Older batches can expire during a rollout. Check `/metrics` on port 8081 for retained bytes and evictions. Monitor free disk separately because indexes, metadata and the write-ahead log use extra space.

### Monitoring and load testing

Scrape `/metrics` on the Schema Registry port. Use `/health/ready` for readiness. In SQLite mode the following metrics help diagnose retention pressure.

| Signal | How to interpret it |
| --- | --- |
| `memkafka_topic_retained_bytes`, `memkafka_topic_reserved_bytes`, `memkafka_shared_limit_bytes` | Compare occupancy to the topic reservation, or sum unreserved topics against the shared limit. |
| `memkafka_topic_oldest_age_seconds`, `memkafka_topic_retention_seconds`, `memkafka_topic_evicted_batches_total` | Check actual history and evictions per topic. |
| `memkafka_consumer_lag_records` | End offset minus committed offset, including records already evicted. |
| `memkafka_consumer_time_to_expiry_seconds` | Age-based time left for the oldest retained unread batch. Size pressure can evict it sooner. Absent when caught up. |
| `memkafka_consumer_expired_records` | A positive value means the committed offset is behind the retained start. Investigate gaps immediately. |
| `memkafka_sqlite_files_bytes` | Combined file lengths for SQLite, WAL and shared memory. Includes reusable pages. |
| `memkafka_volume_available_bytes`, `memkafka_volume_capacity_bytes` | Free space available to the broker and capacity of the mounted filesystem on Unix. |

Consumer metrics use group, topic and partition labels and require a committed offset. They include inactive groups. Monitor the groups relevant to your test. A later offset reset and commit can clear an expired-record warning. Keep scrapes private because they expose topic and group names.

To exercise two active groups and one deliberately stalled group on a temporary broker, use the .NET acceptance runner. The synthetic workload sends uncompressed 1, 4, 16 and 64 KiB payloads in bursts of 500, overflows a separate 2 MiB reservation and checks a quiet topic. Set the record count between 2 and 100,000.

```bash
cargo build --locked
dotnet run --project tests/confluent -- --retention-load 62500
```

## Aspire and mixed host/container clients

Host processes and containers such as Kafbat reach MemKafka over different networks, so they need different advertised addresses. Bind one Kafka listener per network with `--kafka-listener`, naming each listener's own advertised address in the same value. This mirrors the two-listener topology Aspire's own Kafka resource uses (`PLAINTEXT_HOST` for host processes, `PLAINTEXT_INTERNAL` for the container network):

```csharp
var kafka = builder.AddContainer("kafka", "memkafka")
    .WithArgs(
        "--kafka-listener", "listen=0.0.0.0:9092,advertised=localhost:9092",
        "--kafka-listener", "listen=0.0.0.0:9093,advertised=kafka:9093",
        "--schema-registry-listen", "0.0.0.0:8081",
        "--force-auto-create-topics", "true")
    .WithEndpoint(port: 9092, targetPort: 9092, name: "primary", isProxied: false)
    .WithEndpoint(port: 9093, targetPort: 9093, name: "internal", isProxied: false)
    .WithEndpoint(port: 8081, targetPort: 8081, name: "schema-registry", scheme: "http", isProxied: false)
    .WithEndpoint("primary", endpoint => endpoint.TargetHost = "0.0.0.0")
    .WithEndpoint("internal", endpoint => endpoint.TargetHost = "0.0.0.0")
    .WithEndpoint("schema-registry", endpoint => endpoint.TargetHost = "0.0.0.0")
    .WithContainerNetworkAlias("kafka");
```

Host processes bootstrap against `localhost:9092` and are redirected to `localhost:9092`; container clients bootstrap against `kafka:9093` and are redirected to `kafka:9093`. Neither side needs a hostname that resolves on both networks.

### One shared address instead

A single listener still works when every client can resolve the same name. Use an IPv4-only DNS name on the host and register the same name as the Aspire container-network alias:

```csharp
const string kafkaHost = "kafka.127.0.0.1.nip.io";

var kafka = builder.AddContainer("kafka", "memkafka")
    .WithArgs(
        "--kafka-listen", "0.0.0.0:9092",
        "--schema-registry-listen", "0.0.0.0:8081",
        "--force-auto-create-topics", "true",
        "--kafka-advertised-address", $"{kafkaHost}:9092")
    .WithEndpoint(port: 9092, targetPort: 9092, name: "primary", isProxied: false)
    .WithEndpoint(port: 8081, targetPort: 8081, name: "schema-registry", scheme: "http", isProxied: false)
    .WithEndpoint("primary", endpoint => endpoint.TargetHost = "0.0.0.0")
    .WithEndpoint("schema-registry", endpoint => endpoint.TargetHost = "0.0.0.0")
    .WithContainerNetworkAlias(kafkaHost);
```

Point both host clients and container clients at `kafka.127.0.0.1.nip.io:9092`, and use `http://kafka.127.0.0.1.nip.io:8081` for Schema Registry. The explicit IPv4 name avoids `localhost` selecting `::1` on macOS. Force topic creation is useful when application consumers opt out of Kafka auto-creation.

## Defaults

| Setting | Default |
| --- | --- |
| Kafka endpoint | `127.0.0.1:9092` |
| Schema Registry | `http://127.0.0.1:8081` |
| Broker ID | `1` |
| Auto-create topics | `true` |
| Force consumer topic creation | `false` |
| Default partitions | `2` |
| Storage | Memory |

## CLI

```text
--kafka-listener listen=<host:port>[,advertised=<host:port>]   (repeatable)
--kafka-listen <host:port>                                     (single listener)
--kafka-advertised-address <host:port>                         (single listener)
--schema-registry-listen <host:port>
--auto-create-topics <true|false>
--force-auto-create-topics <true|false>
--default-partitions <positive integer>
--storage <memory|sqlite>
--data-dir <directory>                                         (required for SQLite)
--retention-minutes <positive integer>                         (SQLite)
--max-storage-mb <positive integer>                            (SQLite, MiB)
--topic-retention <topic:minutes:MiB>                          (SQLite, repeatable)
--log-level <error|warn|info|debug|trace>
--quiet
```

`--kafka-listener` may be repeated to serve clients that arrive over different networks. Each value names its own fields, so field order is irrelevant and a listener cannot drift away from its advertised address. Repeated flags retain their order in readiness output and the first listener remains the primary compatibility endpoint:

- `listen=<host:port>` — required, the address to bind.
- `advertised=<host:port>` — optional; omitted means the listener advertises its own bound address, exactly as a single-listener setup does.

Each connection is answered with the advertised address of the listener it arrived on, in both Metadata and FindCoordinator responses.

`--kafka-listen` and `--kafka-advertised-address` remain for the single-listener case and are unchanged. Combining them with `--kafka-listener` is rejected.

```bash
memkafka \
  --kafka-listener listen=0.0.0.0:9092,advertised=localhost:9092 \
  --kafka-listener listen=0.0.0.0:9093,advertised=kafka:9093
```

`--force-auto-create-topics true` is an explicit integration-test convenience. When server auto-creation is enabled, it lets named consumer subscriptions create missing topics even if the client sends `allow_auto_topic_creation=false`. The default remains Kafka-compatible and honors the client opt-out.

`--quiet` suppresses informational logs. Fatal startup errors still go to stderr.

## Compatibility target

The v0.1 target is an unmodified real `Confluent.Kafka` client plus Confluent's Avro Schema Registry integration, proven by black-box tests against pinned real client versions.

| Integration | Pinned version | Metadata and topics | Produce and Fetch | Groups and commits | Schema Registry and Avro | UI message browsing |
| --- | --- | --- | --- | --- | --- | --- |
| Confluent.Kafka (.NET) | 2.16.0 | ✅ | ✅ | ✅ | ✅ | — |
| Confluent.Kafka flow profile (.NET) | 2.13.2 | ✅ forced subscriptions | ✅ idempotent | ✅ assignment | — | — |
| Apache Kafka Java client | 4.4.0 | ✅ | ✅ | — | — | — |
| rskafka (Rust) | 0.6.0 | ✅ | ✅ | — | — | — |
| franz-go (Go) | 1.22.4 | ✅ | ✅ | — | — | — |
| Kafbat UI | 1.5.1 | ✅ | Fetch only | ✅ read-only | ✅ Avro decode | ✅ |

`✅` means the capability is verified by a black-box CI test. `✅ forced subscriptions` requires starting MemKafka with `--force-auto-create-topics true`. `—` means it is not covered by that integration's suite, not that it is known to be incompatible. The Kafbat test browses string and Confluent-framed Avro records produced by an independent franz-go client.

**Upgrading an older .NET application?** Confluent.Kafka 2.3.0 and 2.6.0 can select legacy MessageSet records even after negotiating Produce v7. This causes invalid-message errors or timeouts ([issue #3](https://github.com/jonas-lomholdt/memkafka/issues/3)). Upgrade to Confluent.Kafka 2.16.0 and use matching Schema Registry packages for Avro.

The wire schemas and reference broker remain pinned to Kafka 4.3.1. The Java 4.4.0 and franz-go 1.22.4 clients probe ApiVersions v5 and retry with v4 after the broker returns `UNSUPPORTED_VERSION`.

The current black-box suite passes independently with Confluent.Kafka 2.16.0, Apache Kafka Java 4.4.0, pure-Rust rskafka 0.6.0, and pure-Go franz-go 1.22.4 for:

- `ApiVersions` negotiation;
- Metadata lookup and automatic topic creation with two default partitions;
- explicit topic creation with a caller-selected partition count;
- clear rejection of unsupported replication factors;
- acknowledged Produce to an explicit partition;
- Fetch from an earliest or manually selected offset;
- ten sequential records observed at contiguous offsets in partition order;
- a second read from offset `0` without a commit, demonstrating in-process at-least-once redelivery.

The Apache Kafka Java 4.4.0 suite additionally calls the real `Admin.describeCluster()` API, creates two topics, and verifies that CreateTopics, ListTopics, and DescribeTopics all report the same non-zero UUID for each topic. It sets a two-partition response limit while describing five partitions across those topics, proving that `DescribeTopicPartitions` pagination is transparent to the public Admin API.

Topic UUIDs are stable for one process in memory mode and survive restarts in SQLite mode.

Both .NET suites check the actual record format and codec selected by librdkafka. They round-trip keys, values, binary headers and timestamps with no compression, gzip, Snappy, LZ4 and Zstandard. The 2.16.0 suite also verifies that `admin.ClusterId(timeout)` returns `memkafka`.

The Confluent.Kafka suite additionally proves real asynchronous Join/Sync barriers with `cooperative-sticky`; disjoint full coverage of six partitions across consumers A, B, and C; successive incremental rounds; graceful-leave and session-expiry redistribution; explicit seeking and latest reset; automatic and explicit commit restart recovery; independent group offsets; and redelivery after restarting without a commit.

The same pinned .NET suite uses `CachedSchemaRegistryClient`, `AvroSerializer<GenericRecord>`, and `AvroDeserializer<GenericRecord>` to prove automatic registration, global IDs, subject versions, exact-schema deduplication, Confluent wire framing, successful Kafka publish/consume, and missing/unsupported-resource errors.

The separate pinned Confluent.Kafka 2.13.2 flow-profile suite proves that consumer subscriptions auto-create absent named topics in force mode, receive a real group assignment, and publish and consume ordered records through an idempotent producer.

The pinned Kafbat UI v1.5.1 suite keeps its cluster online with an active consumer group, verifies that the group is visible read-only, independently produces unique string and Avro records, and observes both topics through Kafbat's API. It requires Kafbat's message browser to return the exact string value and decoded Avro JSON through the `SchemaRegistry` serde, including the registered subject instead of falling back to raw bytes.

For Schema Registry interoperability, MemKafka exposes `GET /schemas/ids/{id}/versions` and returns every subject/version pair associated with that global schema ID. Unknown IDs return Confluent error `40403`.

MemKafka supports non-transactional idempotent production. It allocates producer IDs at epoch `0`, validates producer identity and per-partition sequence numbers, and deduplicates exact recent retries. SQLite preserves producer IDs and the five most recent append receipts per producer and partition.

The broker currently advertises `Produce 7`, `Fetch 4-10`, `ListOffsets 3`, `Metadata 4-13`, `ApiVersions 3-4`, `CreateTopics 4-7`, `FindCoordinator 2`, `JoinGroup 5`, `SyncGroup 3`, `Heartbeat 3`, `LeaveGroup 1-3`, `OffsetCommit 7`, `OffsetFetch 5`, `ListGroups 0`, `DescribeGroups 0`, `InitProducerId 0`, read-only `DescribeConfigs 1`, `DescribeCluster 2`, and `DescribeTopicPartitions 0`.

Fetch v10 enables Zstandard negotiation with librdkafka. MemKafka serves full Fetch requests and returns session ID zero. It does not cache incremental Fetch sessions.

In the generated [Kafka API capability manifest](docs/compatibility/kafka-api-capabilities.json), `supported.min` preserves the current-client floor and `supported.max` is the present implementation ceiling. They are not a claim that all 19 APIs are behaviorally complete.

The `kafka43` object is Apache Kafka 4.3’s complete stable request-version range and is reference data only—not MemKafka support or a target window. The separate [pinned-client request evidence](docs/compatibility/kafka-4.3-client-requests.json) records the concrete versions requested by each current client against Apache Kafka 4.3.1. For an advertised API, the parity target is derived conceptually from the evidence-backed current-client floor through `kafka43.max`, subject to semantic coverage. The manifest does not materialize that derived parity target as a separate field. Versions below the floor remain outside the compatibility target even when they appear in the full `kafka43` range.

Request capture proves version demand, not behavioral parity or topic-creation timing. CI independently checks the runtime registry against the generated manifest and the live pinned-client capture against its checked-in request evidence. An evidence change requires explicit compatibility review; CI does not currently cross-validate registry floors or proof scenarios against the request-evidence JSON.

MemKafka targets Apache Kafka 4.3 and the pinned current-client matrix, not legacy Kafka clients. Versions below the evidence-backed floor are not compatibility targets, and client upgrades may move the floor upward but never downward merely to admit an older client. The separate Confluent.Kafka 2.13.2 flow profile is an explicit current application-compatibility floor, not a promise to support older releases.

See the [Kafka API parity roadmap](docs/kafka-api-parity-roadmap.md) for the Kafka 4.3 gap matrix and recommended execution order.

CI runs both .NET suites against native and Docker brokers. The 2.13.2 suite requires `--force-auto-create-topics true` when you supply an external broker via `MEMKAFKA_BOOTSTRAP_SERVERS`. CI also runs Java 25, Rust, Go 1.27, and Kafbat UI suites against the image.

MemKafka excludes replication, transactional IDs, transactional and control batches, transactions, exactly-once semantics, producer epoch recovery, broker authentication, TLS, topic deletion, Protobuf, and JSON Schema.

Memory mode retains acknowledged records and committed offsets only until the process exits. In SQLite mode the broker commits writes before acknowledging them. Retained records, committed offsets and schemas survive a restart on the same volume. Clients must reconnect and consumers rejoin. Uncommitted work can replay, and a producer may retry after an unknown outcome. Use acknowledgements for restart tests. `acks=0` has no delivery guarantee.

See the [v0.1 design specification](docs/2026-08-26-memkafka-design.md) for the exact acceptance contract and exclusions.

## License

MemKafka is open source under the [MIT License](LICENSE). Copyright © 2026 Jonas Lomholdt.

## Throughput benchmark

![MemKafka throughput benchmark](docs/benchmarks/throughput.svg)

For the checked-in 1,000,000 × 4,096-byte workload, the median producer rate is exactly **59,279.651315284114 records/s**, the median end-to-end rate is exactly **59,278.700625094956 records/s**, and peak broker RSS is **4,257,611,776 bytes (3.965 GiB)**. This sample was measured on an Apple M1 Pro running Darwin 26.6 at commit `c504630cbac68f845c1d8e724a4b4e6ef563a1ee`; see the [raw JSON](docs/benchmarks/latest.json).

> **Machine-specific sample, not a universal performance guarantee.** Results vary with hardware, operating system, and system load.

Rerun the same benchmark from the repository root:

```bash
benchmarks/throughput/run.sh
```
