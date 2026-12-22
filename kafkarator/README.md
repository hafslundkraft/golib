# Kafkarator

![Version](https://img.shields.io/github/v/tag/hafslundkraft/golib?filter=kafkarator/v*&label=version)

A Go library for connecting to and interacting with Kafka services and the Schema Registry.

The reason for you to use this package, instead of just using a library such as `github.com/confluentinc/confluent-kafka-go/v2` (
which is used internally here), is that this package integrates with the module `github.com/hafslundkraft/golib/telemetry`,
providing automatic OpenTelemetry trace propagation as well as standardized metrics.

The main abstraction is the *Connection* which is created with *New*, as well as simple serialization and deserialization for Avro schemas.

Since the library uses github.com/confluentinc/confluent-kafka-go/v2 which uses the librdkafka (a C library), CGO_ENABLED must be set to 1 when building.

## Usage at a glance
Ceremony exists in this package as with most packages: it must be configured, errors must be handled, etc. All such details
are documented further down. Here, we want to give you an impression of what the package can offer once everything is
set up. For extra clarity, we've omitted all error handling from these sample, we assume that you know how to do that!

### Writing messages
In order to use the serializer, a schema for the topic must be available in the schema registry. If no SubjectNameProvider is given, then the default convention of topic name and "-value" will be used.

```go
ctx := context.Background()

writer, _ := conn.Writer()
serializer := conn.Serializer()
defer writer.Close(ctx)

key := []byte("key")
headers := map[string][]byte{
	"my-key": []byte("my-value"),
}
value := map[string]any{
	"id": "hello",
}

topic := "my-topic"
encoded, err := serializer.Serialize(ctx, topic, value)
if err != nil {
	// handle error
}

message := kafkarator.Message{
	Topic: topic,
    Key: key,
    Headers: headers,
    Value: encoded,
}

err = writer.Write(ctx, &message)
if err != nil {
	// handle error
}

```

### Reading messages

There are four ways to read messages from Kafka, each suited for different use cases:

| Method | What It Does | When to Use | Offset Commits | `maxMessages` |
|--------|--------------|-------------|-----------------|---------------|
| **Processor** | `Reader` with automatic tracing built-in | Need to trace message flow | Automatic after batch | n |
| **ChannelReader** | Simple Go channel streaming | Quick prototypes, simple apps | Automatic per message | 1 |
| **Reader** | Read in batches with full control | High-traffic apps, need control | Manual via `Committer` | n |
| **ReadToEnd** | Read every partition from the beginning to its current end, outside any consumer group | Load a copy of reference data | None | n/a |


#### Processor
In order to use the deserializer, a schema for the topic must be available in the schema registry.
The Processor wraps the Reader and automatically tracks messages as they flow through your system using OpenTelemetry. It reads trace information from message headers (like `traceparent`), creates spans for each message, and only saves your progress when all messages in a batch succeed.

Processor options and their defaults:

| Option | Default | Description |
|--------|---------|-------------|
| `WithProcessorReadTimeout(d)` | `10s` | Max time `ProcessNext` blocks waiting for messages. Must be non-negative. |
| `WithProcessorMaxMessages(n)` | `10` | Max messages processed per `ProcessNext` call. Must be `>= 1`. |
| `WithProcessorAutoOffsetReset(v)` | `OffsetEarliest` | Where to start when the consumer group has no committed offset. Valid values: `OffsetEarliest`, `OffsetLatest`. |

Invalid option values now cause `conn.Processor(...)` to return an error (previously silently coerced or, for `WithProcessorAutoOffsetReset`, caused a nil-func panic).

```go
ctx := context.Background()
deserializer := conn.Deserializer()

// Define handler to process each message
handler := func(ctx context.Context, msg *kafkarator.Message) error {
    var decoded MyStruct
    if err := deserializer.Deserialize(ctx, msg.Topic, msg.Value, &decoded); err != nil {
        return err
    }
    return handleMessage(ctx, decoded)
}

// Create processor with automatic tracing
processor, err := conn.Processor(
    "my-topic",
    handler,
    kafkarator.WithProcessorMaxMessages(10),                        // Process up to 10 messages per call to ProcessNext
    kafkarator.WithProcessorReadTimeout(5*time.Second),             // 5 second read timeout
    kafkarator.WithProcessorAutoOffsetReset(kafkarator.OffsetLatest), // Start from latest if no committed offset
)
defer processor.Close(ctx)

// Process next collection of messages, automatically handling trace context and commits
processed, err := processor.ProcessNext(ctx)
```

> **If the handler returns an error:** `ProcessNext` commits the messages handled before it and returns the error. The next call delivers the failed message and the rest again. To skip a failing message, return `nil` from the handler.

#### ChannelReader
In order to use the deserializer, a schema for the topic must be available in the schema registry. Receive messages, one at a time, as quickly as possible. Suitable for low-volume scenarios. Control around when the reader commits offsets is sacrificed; each message is committed automatically.


```go
ctx := context.Background()
deserializer := conn.Deserializer()
messageChan, _ := conn.ChannelReader(ctx, "my_topic")

go func() {
    for {
        msg, ok := <-messageChan
        if !ok {
            // channel closed
            return
        }
        var decoded MyStruct
        if err := deserializer.Deserialize(ctx, "my-topic", msg.Value, &decoded); err != nil {
            // handle error
            continue
        }
        handleMessage(decoded)
    }
}()
```

#### Reader
In order to use the deserializer, a schema for the topic must be available in the schema registry.
Read messages in batches, commit offsets only when you want. Good for high-volume scenarios where you need full control over error handling and commits. 


```go
ctx := context.Background()
reader, err := conn.Reader("my-topic")
deserializer := conn.Deserializer()
defer reader.Close(ctx)

messages, committer, _ := reader.Read(ctx, 1000, 1*time.Second)

// Process all messages
handleManyMessages(messages)

// You decide when to save progress
_ = committer(ctx)
```

By default, `committer(ctx)` commits the offsets of every message in the batch. To commit offsets only for some messages, pass the handled ones with `kafkarator.WithCommitHandled`: on each partition, it commits up to the offset of the first unhandled message, and later reads return the rest from there. An empty slice means none were handled.

```go
messages, committer, err := reader.Read(ctx, 10, 5*time.Second)
for i := range messages {
    if err := handle(messages[i]); err != nil {
        return errors.Join(err, committer(ctx, kafkarator.WithCommitHandled(messages[:i])))
    }
}
return committer(ctx)
```

If `Read` fails after messages were read, it returns them and the next `Read` returns the error. After `Close`, reads and commits return `kafkarator.ErrReaderClosed`.

#### ReadToEnd
Read every partition of a topic from the beginning, without joining a consumer group, for example to load a copy of reference data. Nothing is committed, so each read covers the whole topic, independently of any other consumer.

```go
ctx, cancel := context.WithTimeout(ctx, time.Minute)
defer cancel()

state := map[string][]byte{}
for msg, err := range conn.ReadToEnd(ctx, "my-compacted-topic") {
    if err != nil {
        // ctx ended before every partition was read to its end, or Kafka failed
        return err
    }
    if msg.Value == nil {
        delete(state, string(msg.Key)) // tombstone
        continue
    }
    state[string(msg.Key)] = msg.Value
}
```

`ReadToEnd` stops at the end each partition had when iteration started, so messages written during the read are not included. Compaction is lazy, so a key can appear more than once; the last one wins. Messages are only in order within a partition, so this holds while each key stays in one partition. Each iteration opens its own consumer and closes it when iteration finishes.

For a complete example with testcontainers and Avro serialization, see [examples/kafkarator_processor_demo](../examples/kafkarator_processor_demo).

## Installation

```bash
go get github.com/hafslundkraft/golib/kafkarator
```

## Configuration

kafkarator is instrumented with OpenTelemetry for logging, metrics and tracing. Telemetry is provided through a small interface:

```go
type TelemetryProvider interface {
	Logger() Logger
	Meter() metric.Meter
	Tracer() trace.Tracer
}

type Logger interface {
	ErrorContext(ctx context.Context, msg string, args ...any)
}

```
kafkarator does not initialize OpenTelemetry itself, this is the responsibility of the application using kafkarator.

If using the golib/telemetry, then you can pass the provider directly as shown in the examples below.

### Using Environment Variables

The library can be configured using environment variables through the `ConfigFromEnvVars()` function:

```go
config, err := kafkarator.ConfigFromEnvVars()
if err != nil {
    log.Fatal(err)
}

tel, _ := telemetry.New(ctx)

conn, err := kafkarator.NewConnection(config, telemetryProvider)
if err != nil {
    log.Fatal(err)
}
```
This section describes v0.6.0 and later. For earlier versions, see
[Versions before v0.6.0](#versions-before-v060).

#### Authentication method

`SNAPPI_KAFKA_AUTH_METHOD` selects how kafkarator authenticates against Kafka and the Schema Registry:

| Value | Kafka | Schema Registry |
|-------|-------|-----------------|
| `password` (default) | SASL SCRAM-SHA-512 with `KAFKA_USERNAME` and `KAFKA_PASSWORD` | Basic auth with `KAFKA_USERNAME` and `KAFKA_PASSWORD` |
| `token` | SASL OAUTHBEARER with a token from the Happi IDP | `Authorization: Bearer` with the same token |
| `none` | No TLS and no authentication | No authentication |

Other values make `ConfigFromEnvVars` return an error. kafkarator never falls back to another method.

With `token`, the token is requested from the IDP at `HAPPI_IDP_ISSUER_URL` with the scope `karapace_schema_read`, and with the host of the first broker as `resource`.

You can provide your own `oauth2.TokenSource` for `token` instead. It is called for every Schema Registry request, so it should cache its tokens, as `oauth2.ReuseTokenSource` does:

```go
ts := oauth2.ReuseTokenSource(nil, myTokenSource)

conn, err := kafkarator.NewConnection(config, telemetry, kafkarator.WithTokenSource(ts))
if err != nil {
    log.Fatal(err)
}
```

#### TLS

The broker and the Schema Registry are verified against the system's trusted CAs, so the image must contain a CA bundle, usually from the distribution's `ca-certificates` package. To verify the broker against another CA, set `Config.CACert` in [programmatic configuration](#programmatic-configuration).

#### Environment variables

| Variable | Required | Description | Example |
|----------|----------|-------------|---------|
| `SNAPPI_KAFKA_BROKER` | Yes | Kafka broker address to use | `broker1:9092` |
| `HAPPI_SYSTEM_NAME` | Yes | Happi system name. Used for consumer group id generation | `my-system` |
| `HAPPI_WORKLOAD_NAME` | Yes | Happi workload/app/job name. Used for consumer group id generation | `my-worker` |
| `HAPPI_ENV` | Yes | Happi environment name. Used for consumer group id generation | `prod` |
| `SNAPPI_KAFKA_AUTH_METHOD` | No | `password`, `token` or `none`. Defaults to `password` | `token` |
| `KAFKA_USERNAME` | With `password` | Username for Kafka and the Schema Registry | `username` |
| `KAFKA_PASSWORD` | With `password` | Password for Kafka and the Schema Registry | `pass` |
| `HAPPI_IDP_ISSUER_URL` | With `token` | Happi IDP issuer URL that tokens are fetched from | |
| `SNAPPI_KAFKA_SCHEMA_REGISTRY_URL` | No | URL to the desired schema registry | `https://url.com:9090` |

Schema Registry is optional. If no Schema Registry URL is set, `ConfigFromEnvVars`/`NewConnection` succeed and the resulting `Connection` will not have a Schema Registry client (calling `Deserializer()` / `Serializer()` will panic).

#### Deprecated variables

If `SNAPPI_KAFKA_BROKER` is unset, the broker is read from `KAFKA_BROKER`, and its certificate is verified against `KAFKA_CA_CERT` if that is set: a file path, the raw PEM, or a base64-encoded PEM. If `SNAPPI_KAFKA_BROKER` is set, `KAFKA_BROKER` and `KAFKA_CA_CERT` are ignored. Likewise, if `SNAPPI_KAFKA_SCHEMA_REGISTRY_URL` is unset, the Schema Registry URL is read from `KAFKA_SCHEMA_REGISTRY_URL`. `ConfigFromEnvVars` logs a warning with the default `slog` logger when it uses any of these variables.

### Programmatic Configuration

Alternatively, you can create a `Config` struct directly:

```go
config := kafkarator.Config{
    Broker:       "broker1:9092",
    AuthMode:     kafkarator.AuthPassword,
    Username:     "username",
    Password:     "pass",
    SystemName:   "my-system",
    WorkloadName: "my-worker",
    Env:          "prod",
}

conn, err := kafkarator.NewConnection(&config, telemetry)
if err != nil {
    log.Fatal(err)
}
```

### Versions before v0.6.0

These versions select the authentication with `KAFKA_AUTH_TYPE` and use Entra tokens for Kafka, fetched with Azure `DefaultAzureCredential`:

| Variable | Required | Description | Example |
|----------|----------|-------------|---------|
| `KAFKA_BROKER` | Yes | Kafka broker address to use | `broker1:9092` |
| `KAFKA_AUTH_TYPE` | Yes | `sasl` (OAUTHBEARER with an Entra token), `tls` (client certificate) or `noauth` | `sasl` |
| `KAFKA_CA_CERT` | Yes | CA certificate: a file path, the raw PEM, or a base64-encoded PEM | `/path/to/ca-cert.pem` |
| `AZURE_KAFKA_SCOPE` | With `sasl`, unless `WithTokenSource` is given | Entra scope for the OAUTHBEARER token | `api://aaaa-bbbb-cccc-dddd` |
| `KAFKA_CERT_FILE` | With `tls` | Path to the client certificate file | `/path/to/client-cert.pem` |
| `KAFKA_KEY_FILE` | With `tls` | Path to the client key file | `/path/to/client-key.pem` |
| `KAFKA_SCHEMA_REGISTRY_URL` | No | URL to the desired schema registry | `https://url.com:9090` |
| `KAFKA_USERNAME` | If `KAFKA_SCHEMA_REGISTRY_URL` is set | Username for the Schema Registry | `username` |
| `KAFKA_PASSWORD` | If `KAFKA_SCHEMA_REGISTRY_URL` is set | Password for the Schema Registry | `pass` |

`HAPPI_SYSTEM_NAME`, `HAPPI_WORKLOAD_NAME` and `HAPPI_ENV` are as in the table above.

### Upgrading to v0.6.0

`KAFKA_AUTH_TYPE`, `AZURE_KAFKA_SCOPE`, `KAFKA_CERT_FILE` and `KAFKA_KEY_FILE` are ignored.

| Before | After |
|--------|-------|
| `KAFKA_AUTH_TYPE=sasl` with `AZURE_KAFKA_SCOPE` | `SNAPPI_KAFKA_AUTH_METHOD=password` or `token` |
| `KAFKA_AUTH_TYPE=noauth` | `SNAPPI_KAFKA_AUTH_METHOD=none` |
| `KAFKA_AUTH_TYPE=tls` with `KAFKA_CERT_FILE` and `KAFKA_KEY_FILE` | Not supported |
| `KAFKA_BROKER` with `KAFKA_CA_CERT` | `SNAPPI_KAFKA_BROKER`, verified against the system's trusted CAs. `KAFKA_BROKER` with optional `KAFKA_CA_CERT` still works, with a warning, see [Deprecated variables](#deprecated-variables) |
| `KAFKA_SCHEMA_REGISTRY_URL` | `SNAPPI_KAFKA_SCHEMA_REGISTRY_URL`. `KAFKA_SCHEMA_REGISTRY_URL` still works, with a warning |

Code that builds `Config` itself must change:

- `AuthSASL`, `AuthTLS`, `SASLConfig`, `TLSConfig`, `Config.SASL`, `Config.TLS`, `SchemaRegistryConfig.SchemaRegistryUser` and `SchemaRegistryConfig.SchemaRegistryPassword` are removed. Use `AuthPassword` or `AuthToken`, and `Config.Username` and `Config.Password`, which are also used for the Schema Registry.
- `WithTokenSource` applies only to `AuthToken`, and its tokens are also used for the Schema Registry.

## Usage

### Testing the Connection

```go
ctx := context.Background()
if err := conn.Test(ctx); err != nil {
    log.Fatalf("Failed to connect to Kafka: %v", err)
}
```

### OpenTelemetry Trace Propagation

This library automatically propagates OpenTelemetry trace context through Kafka messages when a telemetry provider is configured. This enables distributed tracing across your Kafka-based microservices.

kafkarator reads and writes this trace context using its own propagator, independent of whatever (if anything) the host application has configured globally via `otel.SetTextMapPropagator` — no setup is required for trace propagation to work.

### Trace Context Headers

The library uses the W3C Trace Context standard headers:
- `traceparent`: Contains trace ID, span ID, and trace flags
- `tracestate`: Contains vendor-specific trace information (if configured)

These headers are automatically managed by OpenTelemetry and don't require manual intervention.

## Observability

kafkarator follows [OpenTelemetry Semantic Conventions for Messaging](https://opentelemetry.io/docs/specs/semconv/messaging/kafka/) to provide standardized observability.

### Metrics

The library automatically records the following metrics:

| Metric | Type | Description | Attributes |
|--------|------|-------------|------------|
| `messaging.client.sent.messages` | Counter | Number of messages sent to Kafka | `messaging.system=kafka`, `messaging.operation.name=send`, `messaging.destination.name` (topic), `messaging.destination.partition.id`, `error.type` (on failure) |
| `messaging.client.consumed.messages` | Counter | Number of messages consumed from Kafka | `messaging.system=kafka`, `messaging.operation.name=poll`, `messaging.destination.name` (topic), `messaging.consumer.group.name`, `messaging.destination.partition.id` |
| `messaging.client.poll.failures` | Counter | Number of poll failures | `messaging.system=kafka`, `messaging.operation.name=poll`, `messaging.operation.type=receive`, `messaging.destination.name` (topic), `messaging.consumer.group.name`, `error.type` |
| `kafkarator_info` | Gauge | Always 1. Recorded by `NewConnection` | `version` (kafkarator's module version, or `(devel)` when built from a local directory), `auth_method` (`password`, `token` or `none`) |

### Traces

The library creates spans for all Kafka operations:

**Producer spans** (SpanKind: PRODUCER):
- **Name**: `send <topic-name>`
- **Attributes**: `messaging.system=kafka`, `messaging.operation.type=send`, `messaging.operation.name=send`, `messaging.destination.name` (topic), `messaging.destination.partition.id`, `messaging.kafka.offset`, `messaging.kafka.message.key` (if present)

**Poll spans** (SpanKind: CLIENT):
- **Name**: `poll <topic-name>`
- **Attributes**: `messaging.system=kafka`, `messaging.operation.type=receive`, `messaging.operation.name=poll`, `messaging.destination.name` (topic), `messaging.consumer.group.name`, `messaging.batch.message_count` (for multi-message batches), `messaging.destination.partition.id`, `messaging.kafka.offset`

**Process spans** (SpanKind: CONSUMER):
- **Name**: `process <topic-name>`
- **Attributes**: `messaging.system=kafka`, `messaging.operation.type=process`, `messaging.operation.name=process`, `messaging.destination.name` (topic), `messaging.consumer.group.name`, `messaging.destination.partition.id`, `messaging.kafka.offset`

**Commit spans** (SpanKind: CLIENT):
- **Name**: `commit <topic-name>`
- **Attributes**: `messaging.system=kafka`, `messaging.operation.type=settle`, `messaging.operation.name=commit`, `messaging.destination.name` (topic), `messaging.consumer.group.name`

### How Spans Are Correlated

A process span carries an OpenTelemetry [Link](https://opentelemetry.io/docs/specs/otel/trace/api/#link) back to the producer's send span — it does **not** parent to it, and it starts its own trace rather than extending the producer's.

This is deliberate: Kafka topics are durable and replayable. A message can be reprocessed long after it was produced (consumer group reset, backfill, DLQ retry, or just ordinary lag), and by then the producer's trace may already be closed or evicted from the tracing backend's retention window. Parent-child spans assume a bounded request/response lifetime; grafting a new span onto a trace that may be arbitrarily old — or gone — produces incorrect or unqueryable traces. A link records the relationship without depending on the producer's trace still being "live," and correctly represents fan-out too: several consumer groups can each process the same message, each getting their own trace linked back to the same producer span.

### Error Handling

Errors are recorded with low-cardinality error types suitable for metrics:
- **Kafka errors**: `kafka_error_<code>` (e.g., `kafka_error_-191` for partition EOF)
- **Other errors**: `_OTHER`

**Note**: Timeouts are not treated as errors and result in OK span status.

## Testing

Run the tests with:

```bash
go test -v
```

The tests use [testcontainers-go](https://golang.testcontainers.org/) to spin up a real Kafka instance for integration testing.

## License

See LICENSE file for details.
