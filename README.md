# Outbox Forwarder

Outbox Forwarder is a small service that reads messages from a PostgreSQL outbox table and publishes them to configured destination channels.

The service is configured with YAML and/or environment variables. The normal container command is already configured in the image:

```text
outbox run --config /etc/outbox/outbox.yaml
```

If you mount a config file at `/etc/outbox/outbox.yaml`, you do not need to pass container args.

## Publisher-Side Go Library

Applications that create business events can write messages to the PostgreSQL outbox table with the publisher package:

```bash
go get github.com/petretiandrea/outbox-go/pkg/outbox
```

### Versioning

The forwarder and publisher library are separate Go modules in this repository. Root releases use tags such as `v1.7.1`; publisher-library releases use the matching nested-module tag, for example `pkg/outbox/v1.7.1`. The release workflow publishes both tags together. To backfill a previously published root release, run the **Build outbox forwarder image** workflow manually and provide its root tag.

Import the core package and the PostgreSQL publisher:

```go
import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/petretiandrea/outbox-go/pkg/outbox"
	outboxpostgres "github.com/petretiandrea/outbox-go/pkg/outbox/postgres"
)
```

Minimal example with a `pgxpool.Pool`:

```go
func publishOrderCreated(ctx context.Context, pool *pgxpool.Pool) error {
	publisher, err := outboxpostgres.NewPublisher(pool, outboxpostgres.PublisherConfig{
		TableName: "outbox_messages",
	})
	if err != nil {
		return err
	}

	msg := outbox.NewMessage(
		"order-123",
		outbox.Channel("orders.created"),
		outbox.AffinityKey("customer-456"),
		outbox.Payload(`{"order_id":"order-123"}`),
		outbox.Metadata{"content-type": "application/json"},
	)

	return publisher.Publish(ctx, msg)
}
```

For transactional writes, create the publisher with the same `pgx.Tx` used by your business operation:

```go
publisher, err := outboxpostgres.NewPublisher(tx, outboxpostgres.PublisherConfig{})
```

This keeps the business data and outbox message committed together.

## Configuration Model

The config has two top-level sections:

```yaml
source:
  type: postgres
  data:
    # source-specific settings

channels:
  - name: some.logical.channel
    publisher:
      type: rabbitmq
      data:
        # publisher-specific settings
```

`source` tells the forwarder where to read outbox messages from.

`channels` maps outbox message channels to publisher implementations. Each channel name must match the `channel` value stored in the outbox message.

## Minimal PostgreSQL Source

```yaml
source:
  type: postgres
  data:
    dsn: postgres://outbox:outbox@postgres:5432/outbox?sslmode=disable
    table_name: outbox_messages
    batch_size: 100
    poll_interval: 1s
    claim_lease: 30s
    initialize_schema: true
```

Fields:

| Field | Required | Description |
| --- | --- | --- |
| `dsn` | yes | PostgreSQL connection string. |
| `table_name` | no | Must be `outbox_messages`; this is the default. |
| `batch_size` | no | Max messages fetched per poll. Default is `100`. |
| `poll_interval` | no | Delay when no messages are found. Default is `1s`. |
| `claim_lease` | no | How long a forwarder owns a claimed batch before another forwarder can retry it. Default is `30s`; positive values below `1ms` are rejected. |
| `claim_owner` | no | Identifier stored in claimed rows. Default is generated from hostname and process id. Every acquired batch also receives a unique internal claim token, so owners may safely be reused. |
| `max_attempts` | no | Claims allowed before a repeatedly failing message is dead-lettered. Default is `20`; a negative value retries forever. |
| `retry_backoff` | no | Delay before the first retry of a failed message; doubles on each further attempt. Default is `1s`. |
| `max_retry_backoff` | no | Upper bound for the retry delay. Default is `5m`; must not be below `retry_backoff`. |
| `initialize_schema` | no | If `true`, runs embedded PostgreSQL migrations during startup before subscribing. Default is `false`. |

`initialize_schema` is executed before the first subscribe loop. If schema initialization fails, the service fails fast and does not start processing.

The PostgreSQL source and embedded schema initialization use the `outbox_messages` table.

The PostgreSQL source claims rows before publishing and deletes them only after the publish succeeds. Each claim has a random token; delete, release, and renewal require both the configured owner and that token. The source renews a claim while its handler is running. If publishing fails, the claim is released with its token and the row is retried with backoff (see below). If the process crashes after publishing but before delete, or a lease renewal cannot reach PostgreSQL, the message can still be published again after the lease expires. Consumers must therefore treat delivery as at-least-once and use `Message.ID` for idempotency.

### Failures, retries and dead letters

A failure never stops the forwarder, and one bad row never blocks healthy rows:

- **Per-message outcomes.** Messages are published per channel. Rows whose channel published successfully are deleted even if another channel in the same batch failed; only the failed rows are kept. A crash between publishing and deleting can still republish a row, so delivery stays at-least-once.
- **Transient failures** (broker unavailable, timeouts, any publisher error not marked permanent) release the row with exponential backoff (`retry_backoff` up to `max_retry_backoff`, tracked in `next_attempt_at`). Other rows are claimed in the meantime. When the broker recovers the forwarder resumes by itself; no restart is needed. Database errors while claiming or completing are logged and retried with backoff too.
- **Permanent failures** (invalid message, unknown channel, metadata that cannot be decoded) are dead-lettered immediately. A transient failure is dead-lettered after `max_attempts` claims.
- On shutdown, unfinished rows are released immediately and the interrupted attempt is not counted.

Because rows are retried out of order after a failure, ordering across retries is not guaranteed (see below). Run with `initialize_schema: true` or apply migration `000004`, which adds `next_attempt_at` to `outbox_messages` and creates the `outbox_dead_letters` table.

#### Dead-letter queue

The dead-letter queue (DLQ) is the `outbox_dead_letters` table in the same database, so it adds no dependency on a broker and keeps working when every broker is down. A message that fails permanently, or exhausts `max_attempts`, is **moved** out of `outbox_messages` into `outbox_dead_letters` in a single SQL statement (delete plus insert), together with its failure details. The row is therefore never lost, never duplicated and never stuck half-way, it is never claimed again, and healthy rows keep flowing. Delivery of the original messages stays at-least-once.

| Column | Meaning |
| --- | --- |
| `id`, `channel`, `affinity_key`, `payload`, `metadata`, `occurred_at` | The original message, unchanged. |
| `attempts` | Publish attempts made before giving up. |
| `last_error` | Why it was dead-lettered (truncated to 2000 bytes). |
| `dead_lettered_at` | When it was moved. |

Inspect it with:

```sql
SELECT id, channel, attempts, last_error, dead_lettered_at
FROM outbox_dead_letters
ORDER BY dead_lettered_at;
```

#### Replaying dead-lettered messages

After fixing the cause (for example configuring the missing channel), use the `dlq` command. It reads the database from the same config file as `run` (`--config`, `--env-prefix`), so in a container it can be run next to the forwarder:

```sh
outbox dlq list [--channel X] [--id Y] [--limit N]
outbox dlq replay --channel X --dry-run     # preview
outbox dlq replay --channel X               # or --id Y (repeatable) or --all
outbox dlq purge  --id Y                    # permanently delete
```

`replay` and `purge` refuse to run without `--id`, `--channel` or `--all`. `replay` moves the rows back to `outbox_messages` with `attempts` reset, in one transaction; a row whose id is already in the outbox is only removed from the DLQ. The same can be done by hand with a single statement:

```sql
WITH replay AS (
    DELETE FROM outbox_dead_letters
    WHERE id = '...'          -- or WHERE channel = '...'
    RETURNING id, channel, affinity_key, payload, metadata, occurred_at
)
INSERT INTO outbox_messages (id, channel, affinity_key, payload, metadata, occurred_at)
SELECT id, channel, affinity_key, payload, metadata, occurred_at FROM replay;
```

If the payload itself is wrong, fix it in `outbox_dead_letters` first, or delete the row. A replayed message is delivered at-least-once, may arrive out of order relative to newer messages, and is dead-lettered again if it fails again. Consumers must deduplicate on `Message.ID`.

Dead-lettered rows are kept until you delete them, for example `DELETE FROM outbox_dead_letters WHERE dead_lettered_at < now() - interval '30 days'`.

#### Metrics and alerting

The forwarder logs `outbox message dead-lettered` at error level for every row. Set `metrics.address` to expose a Prometheus endpoint (`/metrics`) and a liveness probe (`/healthz`); it is disabled when empty:

```yaml
metrics:
  address: ":9090"   # or OUTBOX_METRICS__ADDRESS=:9090
```

| Metric | Type | Meaning |
| --- | --- | --- |
| `outbox_dead_letters` | gauge | Rows currently in `outbox_dead_letters`, sampled every 15s. Alert when it is above zero. |
| `outbox_dead_lettered_total` | counter | Rows dead-lettered by this forwarder. |
| `outbox_oldest_claimable_age_seconds` | gauge | Age of the oldest row that could be claimed now. Alert when it keeps growing. |
| `outbox_last_snapshot_timestamp_seconds` | gauge | Unix time of the last statistics snapshot. Alert when it goes stale (database unreachable). |
| `outbox_publish_attempts_total{channel,result}` | counter | Publish batches per channel, `result` is `success` or `error`. |
| `outbox_publish_duration_seconds{channel}` | histogram | Time to publish a batch. |

Without `metrics.address` the same values are written as `outbox metric` log lines. When embedding the source, set `SourceConfig.Metrics` to your own implementation.

### Ordering

Within a single PostgreSQL claim batch, messages are passed to a publisher in ascending `occurred_at`, then `id`, order. This is a deterministic batch order only: the forwarder does not serialize an `AffinityKey` across claim batches or multiple forwarder instances. Two workers can publish same-key messages concurrently, and a later message can therefore arrive first. Systems that require strict per-key delivery order must enforce sequencing or serialization at the destination or in the application.

## RabbitMQ Publisher

The publisher reconnects by itself: if the connection or channel is lost (broker restart, network drop, channel error) the next publication opens a new one, so the message is retried instead of failing until it is dead-lettered. A broker nack or an unroutable message keeps the current session.

```yaml
channels:
  - name: orders.created
    publisher:
      type: rabbitmq
      data:
        url: amqp://guest:guest@rabbitmq:5672/
        exchange: outbox.events
        routing_key: orders.created
        content_type: application/json
        delivery_mode: 2
        immediate: false
```

Fields:

| Field | Required | Description |
| --- | --- | --- |
| `url` | yes | RabbitMQ AMQP URL. |
| `exchange` | no | Exchange name. Empty string publishes to the default exchange. |
| `routing_key` | yes | Routing key used for publish. |
| `content_type` | no | Message content type. Default is `application/octet-stream`. |
| `delivery_mode` | no | Must be `2` (persistent); this is also the default. |
| `mandatory` | no | Deprecated and ignored. Publishing is always mandatory so unroutable messages are returned and the outbox row is retained. |
| `immediate` | no | AMQP immediate flag. |

The publisher enables RabbitMQ publisher confirms and waits for a broker ACK for
each message. It uses mandatory routing and persistent delivery. A broker NACK,
connection/channel failure, timeout, or returned (unroutable) publication fails
the batch, so the PostgreSQL source retains the claimed rows. Configure durable
exchanges and queues/bindings where the broker must preserve messages across a
restart. Delivery remains at-least-once: a process failure after a broker ACK and
before the source deletes the row can cause a duplicate publication.

### RabbitMQ Consumer Schema

RabbitMQ messages are published as AMQP properties plus the original payload body:

| AMQP field | Outbox field |
| --- | --- |
| `Body` | `Message.Payload` |
| `MessageId` | `Message.ID` |
| `CorrelationId` | `Message.ID` |
| `Type` | `Message.Channel` |
| `Timestamp` | `Message.OccurredAt` |
| `Headers` | `Message.Metadata` |
| `Headers["affinity_key"]` | `Message.AffinityKey` |

Consumers can use the public AMQP helpers to decode deliveries:

```go
import (
	outboxamqp "github.com/petretiandrea/outbox-go/pkg/outbox/amqp"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handleDelivery(delivery amqp.Delivery) error {
	msg, err := outboxamqp.MessageFromDelivery(delivery)
	if err != nil {
		return err
	}

	// msg.Payload is the application event body.
	// msg.Metadata contains string metadata headers.
	return process(msg)
}
```

## Kafka Publisher

```yaml
channels:
  - name: payments.completed
    publisher:
      type: kafka
      data:
        brokers:
          - kafka:9092
        topic: payments.events
        client_id: outbox-forwarder
        batch_bytes: 1048576
        batch_size: 100
        batch_timeout: 1s
        async: false
```

Fields:

| Field | Required | Description |
| --- | --- | --- |
| `brokers` | yes | List of Kafka brokers. |
| `topic` | yes | Kafka topic. |
| `client_id` | no | Kafka client id. |
| `batch_bytes` | no | Kafka writer batch byte limit. |
| `batch_size` | no | Kafka writer batch size. |
| `batch_timeout` | no | Kafka writer batch timeout, for example `1s`. |
| `async` | no | If `true`, Kafka writer publishes asynchronously. |

## Complete YAML Example

```yaml
source:
  type: postgres
  data:
    dsn: postgres://outbox:outbox@postgres:5432/outbox?sslmode=disable
    table_name: outbox_messages
    batch_size: 100
    poll_interval: 1s
    claim_lease: 30s
    initialize_schema: true

channels:
  - name: orders.created
    publisher:
      type: rabbitmq
      data:
        url: amqp://guest:guest@rabbitmq:5672/
        exchange: outbox.events
        routing_key: orders.created
        content_type: application/json

  - name: payments.completed
    publisher:
      type: kafka
      data:
        brokers:
          - kafka:9092
        topic: payments.events
        client_id: outbox-forwarder
```

## Environment Variables

The service also supports configuration through environment variables.

Rules:

- Default prefix is `OUTBOX_`.
- Use double underscores `__` for nested paths.
- Environment variables override values loaded from the YAML file.
- YAML values do not expand `${VARIABLE}` placeholders.

PostgreSQL source via env:

```bash
OUTBOX_SOURCE__TYPE=postgres
OUTBOX_SOURCE__DATA__DSN=postgres://outbox:outbox@postgres:5432/outbox?sslmode=disable
OUTBOX_SOURCE__DATA__TABLE_NAME=outbox_messages
OUTBOX_SOURCE__DATA__BATCH_SIZE=100
OUTBOX_SOURCE__DATA__POLL_INTERVAL=1s
OUTBOX_SOURCE__DATA__CLAIM_LEASE=30s
OUTBOX_SOURCE__DATA__INITIALIZE_SCHEMA=true
```

RabbitMQ channel via env:

```bash
OUTBOX_CHANNELS__0__NAME=orders.created
OUTBOX_CHANNELS__0__PUBLISHER__TYPE=rabbitmq
OUTBOX_CHANNELS__0__PUBLISHER__DATA__URL=amqp://guest:guest@rabbitmq:5672/
OUTBOX_CHANNELS__0__PUBLISHER__DATA__EXCHANGE=outbox.events
OUTBOX_CHANNELS__0__PUBLISHER__DATA__ROUTING_KEY=orders.created
OUTBOX_CHANNELS__0__PUBLISHER__DATA__CONTENT_TYPE=application/json
```

Kafka channel via env:

```bash
OUTBOX_CHANNELS__1__NAME=payments.completed
OUTBOX_CHANNELS__1__PUBLISHER__TYPE=kafka
OUTBOX_CHANNELS__1__PUBLISHER__DATA__BROKERS__0=kafka:9092
OUTBOX_CHANNELS__1__PUBLISHER__DATA__TOPIC=payments.events
OUTBOX_CHANNELS__1__PUBLISHER__DATA__CLIENT_ID=outbox-forwarder
```

For humans, the recommended production pattern is:

- YAML ConfigMap for non-secret structure.
- Environment variables or Secrets for DSN, passwords, tokens, and broker URLs.

## Running Locally

Run with a YAML config:

```bash
go run ./cmd run --config outbox.example.yaml
```

Run with env only:

```bash
OUTBOX_SOURCE__TYPE=postgres \
OUTBOX_SOURCE__DATA__DSN='postgres://outbox:outbox@localhost:5432/outbox?sslmode=disable' \
OUTBOX_SOURCE__DATA__INITIALIZE_SCHEMA=true \
OUTBOX_SOURCE__DATA__CLAIM_LEASE=30s \
OUTBOX_CHANNELS__0__NAME=orders.created \
OUTBOX_CHANNELS__0__PUBLISHER__TYPE=rabbitmq \
OUTBOX_CHANNELS__0__PUBLISHER__DATA__URL='amqp://guest:guest@localhost:5672/' \
OUTBOX_CHANNELS__0__PUBLISHER__DATA__ROUTING_KEY='orders.created' \
go run ./cmd run
```

On Windows PowerShell:

```powershell
$env:OUTBOX_SOURCE__TYPE = "postgres"
$env:OUTBOX_SOURCE__DATA__DSN = "postgres://outbox:outbox@localhost:5432/outbox?sslmode=disable"
$env:OUTBOX_SOURCE__DATA__INITIALIZE_SCHEMA = "true"
$env:OUTBOX_SOURCE__DATA__CLAIM_LEASE = "30s"
$env:OUTBOX_CHANNELS__0__NAME = "orders.created"
$env:OUTBOX_CHANNELS__0__PUBLISHER__TYPE = "rabbitmq"
$env:OUTBOX_CHANNELS__0__PUBLISHER__DATA__URL = "amqp://guest:guest@localhost:5672/"
$env:OUTBOX_CHANNELS__0__PUBLISHER__DATA__ROUTING_KEY = "orders.created"
go run ./cmd run
```

## Running With Docker

The image default command is:

```text
outbox run --config /etc/outbox/outbox.yaml
```

If the config file is mounted at `/etc/outbox/outbox.yaml`, no args are needed.

```bash
docker run --rm \
  -v "$PWD/outbox.example.yaml:/etc/outbox/outbox.yaml:ro" \
  your-dockerhub-user/outbox-forwarder:latest
```

Override only the DSN with an environment variable:

```bash
docker run --rm \
  -v "$PWD/outbox.example.yaml:/etc/outbox/outbox.yaml:ro" \
  -e OUTBOX_SOURCE__DATA__DSN='postgres://outbox:outbox@postgres:5432/outbox?sslmode=disable' \
  your-dockerhub-user/outbox-forwarder:latest
```

## Kubernetes Deployment Example

ConfigMap:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: outbox-forwarder-config
data:
  outbox.yaml: |
    source:
      type: postgres
      data:
        table_name: outbox_messages
        batch_size: 100
        poll_interval: 1s
        claim_lease: 30s
        initialize_schema: true

    channels:
      - name: orders.created
        publisher:
          type: rabbitmq
          data:
            exchange: outbox.events
            routing_key: orders.created
            content_type: application/json
```

Secret:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: outbox-forwarder-secrets
type: Opaque
stringData:
  postgres-dsn: postgres://outbox:outbox@postgres:5432/outbox?sslmode=disable
  rabbitmq-url: amqp://guest:guest@rabbitmq:5672/
```

Deployment:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: outbox-forwarder
spec:
  replicas: 1
  selector:
    matchLabels:
      app: outbox-forwarder
  template:
    metadata:
      labels:
        app: outbox-forwarder
    spec:
      containers:
        - name: outbox-forwarder
          image: your-dockerhub-user/outbox-forwarder:latest
          env:
            - name: OUTBOX_SOURCE__DATA__DSN
              valueFrom:
                secretKeyRef:
                  name: outbox-forwarder-secrets
                  key: postgres-dsn
            - name: OUTBOX_CHANNELS__0__PUBLISHER__DATA__URL
              valueFrom:
                secretKeyRef:
                  name: outbox-forwarder-secrets
                  key: rabbitmq-url
          volumeMounts:
            - name: config
              mountPath: /etc/outbox
              readOnly: true
      volumes:
        - name: config
          configMap:
            name: outbox-forwarder-config
```

No `args` are required in this Deployment because the Docker image already defaults to:

```text
run --config /etc/outbox/outbox.yaml
```

Only add `args` if you mount the config somewhere else.

## Operational Notes

- Start with `replicas: 1`.
- The forwarder uses at-least-once delivery. Consumers should be idempotent by `Message.ID`.
- Multiple replicas can share the same table because rows are claimed with a lease before publishing.
- `AffinityKey` is not a cross-replica ordering lock; it identifies a destination partition or shard only.
- Choose a `claim_lease` that tolerates transient database outages. Active handlers renew their lease, but if renewal fails the claim can be reclaimed after the last successful lease; a slow handler may then overlap with the new worker. Completion from the stale claim is fenced, but a publish already in flight cannot be undone.
- `initialize_schema: true` is useful for development and simple deployments.
- In stricter production environments, you may prefer to run migrations outside the service and set `initialize_schema: false`.
- The forwarder fails startup if the source or publishers cannot be created.
- The service does not expand `${ENV_VAR}` inside YAML values.
- Use env overrides for secrets.

## Troubleshooting

`postgres source dsn is required`

The service did not receive `source.data.dsn`. Add it to YAML or set `OUTBOX_SOURCE__DATA__DSN`.

`unsupported source type`

Set `source.type: postgres`.

`unsupported publisher type`

Publisher type must be `rabbitmq`, `rabbit`, or `kafka`.

`postgres source only supports table_name "outbox_messages"`

The generated PostgreSQL queries target the default table. Use `table_name: outbox_messages`.

No messages are published.

Check that the message `channel` stored in PostgreSQL exactly matches one of the configured `channels[].name` values.

RabbitMQ publish fails.

Check `url`, `exchange`, and `routing_key`. If publishing to the default exchange, leave `exchange` empty and set `routing_key` to the queue name.

Kafka publish fails.

Check that at least one broker is reachable and that `topic` is set.
