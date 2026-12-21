package kafkarator

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/semconv/v1.38.0/messagingconv"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"

	"github.com/hafslundkraft/golib/kafkarator/internal/auth"
)

// Connection represents a Connection to a Kafka service. Connection supports both writing
// and reading messages.
//
// Four modes of reading are supported: ChannelReader, Reader, Processor and ReadToEnd.
// The first three read as members of a consumer group. This means that multiple copies of
// the service using this library can be started simultaneously, and Kafka will automatically
// balance consumption between the consumers, i.e. the service can be scaled horizontally. Of
// course, this only makes sense if the topic has more than one partition.
//
// ChannelReader exposes a channel that emits messages, and is best for low volume scenarios.
// Reader is best for high volume scenarios and/or situations where the client needs to
// control exactly how and when offsets are committed. Processor is a higher-level
// abstraction that wraps Reader with automatic trace propagation and offset management.
//
// ReadToEnd reads every partition of a topic outside any consumer group, for
// example to load a copy of reference data.
//
// For writing, a writer is exposed. It supports writing messages, one at a time.
//
// Connection holds no broker connection of its own: it is a factory that carries
// configuration, telemetry and a Schema Registry client, and builds a fresh
// producer or consumer on each Writer, Reader, Processor or ChannelReader call,
// and on each iteration of ReadToEnd. Each of those owns its Kafka handle and
// its OAuth refresh loop, and must be closed individually, with two exceptions.
// ReadToEnd closes its consumer when iteration finishes. The Reader behind
// ChannelReader is owned by the returned channel's goroutine and closed when
// that goroutine exits. Cancellation is only observed between messages, so
// callers must keep receiving until the channel closes; abandoning it strands
// the goroutine, and the Reader and refresh loop with it.
type Connection struct {
	config    Config
	configMap *kafka.ConfigMap
	tel       TelemetryProvider
	srClient  SchemaRegistryClient

	tokenProvider auth.AccessTokenProvider // this is optional
}

// TelemetryProvider interface providing logger, metrics and tracing
type TelemetryProvider interface {
	Logger() *slog.Logger
	Meter() metric.Meter
	Tracer() trace.Tracer
}

// Option ... to pass to the NewConnection() connection
type Option func(*options)

type options struct {
	tokenSource oauth2.TokenSource
	srClient    SchemaRegistryClient
}

// WithTokenSource sets the source of the tokens sent to Kafka and the Schema
// Registry with [AuthToken], in place of the workload's Keycloak tokens. Other
// auth modes ignore it.
//
// ts is called for every Schema Registry request, so it should cache its
// tokens, as [oauth2.ReuseTokenSource] does. ts is also called from the OAuth refresh loop, which cannot cancel it: oauth2.TokenSource
// takes no context. Back ts with an http.Client that has a timeout, otherwise a stalled
// token fetch blocks whoever is waiting for the loop to exit — Writer.Close,
// Reader.Close, Processor.Close or Connection.Test — for as long as it lasts.
func WithTokenSource(ts oauth2.TokenSource) Option {
	return func(o *options) {
		o.tokenSource = ts
	}
}

// WithSchemaRegistryClient sets the schema registry client to use internally.
// This is useful for tests and examples using mock schema registries.
func WithSchemaRegistryClient(client SchemaRegistryClient) Option {
	return func(o *options) {
		o.srClient = client
	}
}

// NewConnection returns a Connection for config. It records the library
// version and config.AuthMode in the kafkarator_info metric.
//
// With [AuthToken], the tokens come from the source given by [WithTokenSource],
// or else from Keycloak for the Happi workload, configured by the Happi
// platform's environment variables. NewConnection fails if that configuration
// is missing, but fetches no token; the methods that open a Kafka client, such
// as Writer and Reader, fail if no token can be fetched.
func NewConnection(
	config *Config,
	tel TelemetryProvider,
	opts ...Option,
) (*Connection, error) {
	if config == nil {
		return nil, fmt.Errorf("config is nil")
	}
	if tel == nil {
		return nil, fmt.Errorf("telemetry provider is nil")
	}

	var o options
	for _, opt := range opts {
		opt(&o)
	}

	configMap, err := buildKafkaConfigMap(config)
	if err != nil {
		return nil, fmt.Errorf("failed building Kafka config map: %w", err)
	}

	var (
		tp auth.AccessTokenProvider
		ts oauth2.TokenSource
	)

	if config.AuthMode == AuthToken {
		ts = o.tokenSource
		if ts == nil {
			ts, err = newWorkloadTokenSource(config.Broker)
			if err != nil {
				return nil, fmt.Errorf("create token source: %w", err)
			}
		}
		tp = auth.NewOAuth2TokenSourceAdapter(ts)
	}

	srClient := o.srClient
	if srClient == nil && config.SchemaRegistryConfig.SchemaRegistryURL != "" {
		srAuth, err := newSchemaRegistryAuth(config, ts)
		if err != nil {
			return nil, fmt.Errorf("schema registry auth: %w", err)
		}
		srClient, err = newSchemaRegistryClient(&config.SchemaRegistryConfig, srAuth, tel)
		if err != nil {
			return nil, fmt.Errorf("schema registry client: %w", err)
		}
	}

	if err := recordInfo(context.Background(), tel.Meter(), config.AuthMode); err != nil {
		return nil, err
	}

	return &Connection{
		config:        *config,
		tel:           tel,
		configMap:     configMap,
		srClient:      srClient,
		tokenProvider: tp,
	}, nil
}

// Test tests whether a Connection to Kafka has been established. It is designed to be called early by the client
// application so that apps can fail early if something is wrong with the Connection.
func (c *Connection) Test(ctx context.Context) error {
	conf := cloneConfigMap(c.configMap)
	admin, err := kafka.NewAdminClient(&conf)
	if err != nil {
		return fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	if c.config.AuthMode == AuthToken {
		// The refresh loop is scoped to this call: the admin client does not
		// outlive Test, so neither should the goroutine feeding it tokens.
		stopAuth, err := c.startOAuth(ctx, admin)
		if err != nil {
			return fmt.Errorf("create token provider: %w", err)
		}
		// Registered after admin.Close and therefore run before it: the loop
		// must be gone before the handle it writes to is destroyed.
		defer stopAuth()
	}

	_, err = admin.GetMetadata(nil, true, 5_000)
	if err != nil {
		return fmt.Errorf("metadata failed: %w", err)
	}

	return nil
}

// Serializer returns a serializer for serializing Go objects to Avro bytes
func (c *Connection) Serializer() ValueSerializer {
	return newAvroSerializer(c.srClient, c.tel)
}

// Writer returns a writer for writing messages to Kafka.
func (c *Connection) Writer() (_ *Writer, err error) {
	conf := cloneConfigMap(c.configMap)

	p, err := kafka.NewProducer(&conf)
	if err != nil {
		return nil, fmt.Errorf("create producer: %w", err)
	}

	// Unwind on failure; on success ownership transfers to the Writer.
	var stopAuth func()
	defer func() {
		if err != nil {
			if stopAuth != nil {
				stopAuth()
			}
			p.Close()
		}
	}()

	if c.config.AuthMode == AuthToken {
		// The refresh loop is scoped to this producer, not to the Connection:
		// it must stop when the writer is closed, not at process exit.
		if stopAuth, err = c.startOAuth(context.Background(), p); err != nil {
			return nil, err
		}
	}

	counter, err := messagingconv.NewClientSentMessages(c.tel.Meter())
	if err != nil {
		return nil, fmt.Errorf("create sent messages counter: %w", err)
	}

	opDuration, err := messagingconv.NewClientOperationDuration(
		c.tel.Meter(),
		metric.WithExplicitBucketBoundaries(messagingDurationBuckets...),
	)
	if err != nil {
		p.Close()
		return nil, fmt.Errorf("create operation duration histogram: %w", err)
	}

	return newWriter(p, counter, opDuration, parseServerInfo(c.config.Broker), c.tel, stopAuth), nil
}

// Deserializer returns a deserializer for deserializing Avro bytes to Go objects
func (c *Connection) Deserializer() ValueDeserializer {
	return newAvroDeserializer(c.srClient, c.tel)
}

// SchemaRegistryClient returns the underlying Schema Registry client.
// Useful for sub-packages (e.g. claimcheck) that need direct SR access.
func (c *Connection) SchemaRegistryClient() SchemaRegistryClient {
	return c.srClient
}

// Tracer returns the OpenTelemetry tracer from the connection's TelemetryProvider.
// Useful for sub-packages (e.g. claimcheck) that need to emit spans.
func (c *Connection) Tracer() trace.Tracer {
	return c.tel.Tracer()
}

// Logger returns the slog.Logger from the connection's TelemetryProvider.
// Useful for sub-packages (e.g. claimcheck) that need structured logging.
func (c *Connection) Logger() *slog.Logger {
	return c.tel.Logger()
}

// Config returns a copy of the connection's configuration.
func (c *Connection) Config() Config {
	return c.config
}

// ReaderOption for options to pass to the Reader() function
type ReaderOption func(*readerOptions) error

type readerOptions struct {
	autoOffsetReset AutoOffsetReset
}

func defaultReaderOptions() readerOptions {
	return readerOptions{
		autoOffsetReset: OffsetEarliest,
	}
}

// WithReaderAutoOffsetReset overrides Kafka auto.offset.reset.
// Default is `earliest` if not provided.
// Possible values:
//   - `earliest`: start from the earliest available offset when no committed offset exists
//   - `latest`: start from the latest offset when no committed offset exists
func WithReaderAutoOffsetReset(v AutoOffsetReset) ReaderOption {
	return func(o *readerOptions) error {
		if err := v.validate(); err != nil {
			return fmt.Errorf("WithReaderAutoOffsetReset: %w", err)
		}
		o.autoOffsetReset = v
		return nil
	}
}

// Reader returns a reader that is used to fetch messages from Kafka.
func (c *Connection) Reader(topic string, opts ...ReaderOption) (_ *Reader, err error) {
	ro := defaultReaderOptions()

	for _, opt := range opts {
		if err := opt(&ro); err != nil {
			return nil, fmt.Errorf("reader option failed: %w", err)
		}
	}

	conf := cloneConfigMap(c.configMap)
	group, err := c.consumerGroupName(topic)
	if err != nil {
		return nil, fmt.Errorf("consumer group name: %w", err)
	}

	applyConsumerConfig(conf, group, ro.autoOffsetReset, c.config.MaxPollIntervalMs)

	core, err := c.openConsumer(conf, topic, group)
	if err != nil {
		return nil, err
	}

	if err := core.consumer.Subscribe(topic, nil); err != nil {
		_ = core.close()
		return nil, fmt.Errorf("subscribe: %w", err)
	}

	return newReader(core), nil
}

// ReadToEnd returns an iterator over the messages in every partition of topic,
// from the beginning up to each partition's high watermark as determined when
// iteration starts. It joins no consumer group and commits nothing, so each
// iteration reads the whole topic, independently of any other consumer. Use it
// when you need all of a topic's data, such as reference data.
//
// Errors Kafka recovers from, such as a lost connection, are retried until ctx
// ends, so give ctx a deadline. If iteration finishes without an error, every
// partition has been read up to its high watermark. Otherwise, the last value
// is an error.
//
// If the topic's producers use transactions, a partition with a transaction
// still open is read up to the last message before that transaction. Later
// iterations read past it once it is committed or aborted.
func (c *Connection) ReadToEnd(ctx context.Context, topic string) iter.Seq2[Message, error] {
	return func(yield func(Message, error) bool) {
		core, err := c.openReadToEndConsumer(topic)
		if err != nil {
			yield(Message{}, err)
			return
		}
		defer func() { _ = core.close() }()

		if err := readToEnd(ctx, core, yield); err != nil {
			yield(Message{}, err)
		}
	}
}

// openReadToEndConsumer opens a consumer for [Connection.ReadToEnd]. The
// caller must close it.
func (c *Connection) openReadToEndConsumer(topic string) (*consumerCore, error) {
	group, err := c.consumerGroupName(topic)
	if err != nil {
		return nil, fmt.Errorf("consumer group name: %w", err)
	}

	conf := cloneConfigMap(c.configMap)
	// Assign needs a group.id although assigned partitions join no group, and
	// the group's coordinator is looked up, which needs authorization for the
	// group. The workload is only authorized for its own.
	conf["group.id"] = group
	conf["enable.auto.commit"] = false
	// Applies when retention deletes messages ahead of the read.
	conf["auto.offset.reset"] = string(OffsetEarliest)
	// Reports each partition's end. ReadToEnd needs it when the end is not a
	// message: transaction markers, or an open transaction holding the read
	// back.
	conf["enable.partition.eof"] = true

	return c.openConsumer(conf, topic, "")
}

// openConsumer creates a consumer from conf and starts the OAuth refresh loop
// feeding it with [AuthToken]. The consumer is neither subscribed nor assigned;
// that is up to the caller, who must close it. group is the consumer group
// recorded in telemetry, and may be empty.
func (c *Connection) openConsumer(conf kafka.ConfigMap, topic, group string) (_ *consumerCore, err error) {
	consumer, err := kafka.NewConsumer(&conf)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}

	// Unwind on failure; on success ownership transfers to the caller.
	var stopAuth func()
	defer func() {
		if err != nil {
			if stopAuth != nil {
				stopAuth()
			}
			_ = consumer.Close()
		}
	}()

	if c.config.AuthMode == AuthToken {
		// The refresh loop is scoped to this consumer, not to the Connection:
		// it must stop when the consumer is closed, not at process exit.
		if stopAuth, err = c.startOAuth(context.Background(), consumer); err != nil {
			return nil, err
		}
	}

	counter, err := messagingconv.NewClientConsumedMessages(c.tel.Meter())
	if err != nil {
		return nil, fmt.Errorf("create consumed messages counter: %w", err)
	}

	opDuration, err := messagingconv.NewClientOperationDuration(
		c.tel.Meter(),
		metric.WithExplicitBucketBoundaries(messagingDurationBuckets...),
	)
	if err != nil {
		return nil, fmt.Errorf("create operation duration histogram: %w", err)
	}

	return newConsumerCore(
		consumer,
		counter,
		opDuration,
		parseServerInfo(c.config.Broker),
		c.tel,
		topic,
		group,
		stopAuth,
	), nil
}

// Processor returns a processor that automatically handles trace propagation and span management
// for message processing. It wraps a Reader and provides a higher-level abstraction where:
//   - Messages are read in groups (up to maxMessages per ProcessNext call)
//   - Trace context is automatically extracted from message headers
//   - Processing spans are created for each message
//   - Handler is called once per message individually
//   - Offsets are committed once after all messages are successfully processed
//
// The handler function is called for each message individually with a context that includes
// the propagated trace. If any message fails, processing stops and offsets are NOT committed.
//
// This is ideal for services that want automatic distributed tracing and offset management
// without manual span handling. For more control over reading and committing, use Reader() instead.
//
// Use ProcessorOption to configure optional parameters like readTimeout.
func (c *Connection) Processor(
	topic string,
	handler ProcessFunc,
	opts ...ProcessorOption,
) (*Processor, error) {
	cfg := defaultProcessorConfig()
	for _, opt := range opts {
		if err := opt(&cfg); err != nil {
			return nil, fmt.Errorf("processor option failed: %w", err)
		}
	}

	reader, err := c.Reader(topic,
		WithReaderAutoOffsetReset(cfg.autoOffsetReset),
	)
	if err != nil {
		return nil, fmt.Errorf("creating reader: %w", err)
	}

	processDuration, err := messagingconv.NewProcessDuration(
		c.tel.Meter(),
		metric.WithExplicitBucketBoundaries(messagingDurationBuckets...),
	)
	if err != nil {
		_ = reader.Close(context.Background())
		return nil, fmt.Errorf("create process duration histogram: %w", err)
	}

	return newProcessor(reader, c.tel, handler, cfg.readTimeout, cfg.maxMessages, processDuration), nil
}

// ChannelReader returns a channel that emits messages from the given Kafka topic.
//
// If an internal error is raised, the error will be logged, and the channel will be closed.
//
// The offset of each message is committed automatically. This potentially has significant
// performance consequences. Also, it sacrifices control, for instance the client's handling of a message
// might fail its offset is committed. Please use Reader if you are concerned about performance, or you
// want to explicitly commit offsets.
func (c *Connection) ChannelReader(
	ctx context.Context,
	topic string,
) (<-chan Message, error) {
	reader, err := c.Reader(topic)
	if err != nil {
		return nil, fmt.Errorf("creating reader: %w", err)
	}

	outgoing := make(chan Message)

	go func() {
		defer reader.Close(ctx)
		defer close(outgoing)

		for {
			select {
			case <-ctx.Done():
				// Caller is stopping the consumer
				return

			default:
				// Read max 1 message, wait up to 10 seconds
				msgs, committer, err := reader.Read(ctx, 1, 10*time.Second)
				if err != nil {
					// Reader already logs errors; exit silently
					return
				}

				for _, m := range msgs {
					outgoing <- m
				}

				if err := committer(ctx); err != nil {
					return
				}
			}
		}
	}()

	return outgoing, nil
}

// startOAuth starts the OAuth refresh loop feeding tr. The returned stop
// function terminates the loop and blocks until it has exited; the caller owns
// it and must call it before tearing tr down.
func (c *Connection) startOAuth(ctx context.Context, tr auth.TokenReceiver) (func(), error) {
	tracer := c.tel.Tracer()
	if c.tokenProvider == nil {
		return nil, fmt.Errorf("no token provider configured")
	}

	stop, err := auth.StartOAuthRefreshLoop(ctx, c.tokenProvider, tr, tracer)
	if err != nil {
		return nil, fmt.Errorf("start oauth refresh loop: %w", err)
	}

	return stop, nil
}

func (c *Connection) consumerGroupName(topic string) (string, error) {
	system := strings.TrimSpace(c.config.SystemName)
	env := strings.TrimSpace(c.config.Env)
	workloadName := strings.TrimSpace(c.config.WorkloadName)
	topic = strings.TrimSpace(topic)

	if system == "" || env == "" || workloadName == "" {
		return "", fmt.Errorf("system name, env and workload name must be set in config")
	}

	if topic == "" {
		return "", fmt.Errorf("topic cannot be empty")
	}

	return fmt.Sprintf("%s.%s.%s.%s", system, env, workloadName, topic), nil
}
