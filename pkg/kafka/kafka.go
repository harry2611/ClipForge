// Package kafka publishes outbox events and consumes topics at least once.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/telemetry"
)

const (
	TopicUploadCompleted = "upload.completed"
	TopicClipRequested   = "clip.requested"
	TopicClipStatus      = "clip.status"
	TopicClipChanged     = "clip.changed"
	TopicViewRecorded    = "view.recorded"

	deliveryTimeout = 10 * time.Second
	partitions      = 6
	traceHeader     = "traceparent"
)

var (
	handleSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "kafka_handle_duration_seconds", Help: "Time to handle a record, including retries.",
		Buckets: prometheus.ExponentialBuckets(.001, 4, 8),
	}, []string{"topic"})
	delaySeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "kafka_delay_seconds", Help: "Age of a record when handling starts.",
		Buckets: prometheus.ExponentialBuckets(.005, 4, 9),
	}, []string{"topic"})
	failures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_handle_failures_total", Help: "Failed attempts to handle a record.",
	}, []string{"topic"})
	deadLetters = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_dead_letters_total", Help: "Records moved to the dead-letter topic.",
	}, []string{"topic"})
)

// ErrPoison marks a record that can never be handled. Consume moves such
// records to the dead-letter topic instead of retrying them.
var ErrPoison = errors.New("unprocessable record")

// DeadLetter names the topic for records that could not be processed.
func DeadLetter(topic string) string { return topic + ".dlq" }

func NewClient(brokers string, opts ...kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return cl, nil
}

func NewConsumer(brokers, group string, topics ...string) (*kgo.Client, error) {
	for _, t := range topics {
		deadLetters.WithLabelValues(t) // starts at zero, so that alerts see the first one
	}
	return NewClient(brokers, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed only after records are handled, and partitions
		// stay ours while a batch is in progress.
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
}

// EnsureTopics creates topics and their dead-letter topics if needed. It is for
// local use; deployed topics are provisioned with the infrastructure.
func EnsureTopics(ctx context.Context, brokers string, topics ...string) error {
	cl, err := NewClient(brokers)
	if err != nil {
		return err
	}
	defer cl.Close()
	var all []string
	for _, t := range topics {
		all = append(all, t, DeadLetter(t))
	}
	resp, err := kadm.NewClient(cl).CreateTopics(ctx, partitions, -1, nil, all...)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

// Publisher sends outbox events, waiting until all in-sync replicas have them.
type Publisher struct{ Client *kgo.Client }

func (p Publisher) Publish(ctx context.Context, events []outbox.Event) error {
	records := make([]*kgo.Record, len(events))
	for i, e := range events {
		tp := e.Traceparent
		if tp == "" { // sent directly, not from an outbox
			tp = telemetry.Traceparent(ctx)
		}
		records[i] = &kgo.Record{
			Topic: e.Topic, Key: []byte(e.Key), Value: e.Payload, // the key picks the partition, which keeps order
			Headers: []kgo.RecordHeader{{Key: "event-id", Value: []byte(e.ID.String())}, {Key: traceHeader, Value: []byte(tp)}},
		}
	}
	return p.Client.ProduceSync(ctx, records...).FirstErr()
}

// NewTailer returns a client that reads every partition of topic from now on,
// without a consumer group. Use it with Tail when each replica needs every event
// and may miss those sent while it was down.
func NewTailer(brokers, topic string) (*kgo.Client, error) {
	return NewClient(brokers, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
}

// Tail passes each record's value to handle until ctx is done. Failures are
// logged and skipped.
func Tail(ctx context.Context, cl *kgo.Client, log *slog.Logger, handle func(context.Context, []byte) error) {
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			log.WarnContext(ctx, "fetch", "topic", topic, "partition", partition, "error", err)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			if err := handle(ctx, r.Value); err != nil {
				log.WarnContext(ctx, "skipping record", "topic", r.Topic, "offset", r.Offset, "error", err)
			}
		})
	}
}

// Consume passes each record's value to handle until ctx is done. A failing
// record is retried with backoff and holds up its partition, because skipping
// it would lose it. Records may be delivered more than once.
func Consume(ctx context.Context, cl *kgo.Client, log *slog.Logger, handle func(context.Context, []byte) error) {
	for {
		fetches := cl.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			cl.AllowRebalance()
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			log.ErrorContext(ctx, "fetch", "topic", topic, "partition", partition, "error", err)
		})
		records := fetches.Records()
		for _, r := range records {
			if !process(ctx, cl, log, r, handle) {
				cl.AllowRebalance()
				return
			}
		}
		if err := cl.CommitRecords(ctx, records...); err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "commit offsets; records will be redelivered", "error", err)
		}
		cl.AllowRebalance()
	}
}

// process reports false if ctx ended before the record was dealt with.
func process(ctx context.Context, cl *kgo.Client, log *slog.Logger, r *kgo.Record, handle func(context.Context, []byte) error) bool {
	for _, h := range r.Headers {
		if h.Key == traceHeader {
			ctx = telemetry.WithTraceparent(ctx, string(h.Value))
		}
	}
	ctx, span := telemetry.Span(ctx, "consume "+r.Topic, trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()
	start := time.Now()
	delaySeconds.WithLabelValues(r.Topic).Observe(start.Sub(r.Timestamp).Seconds())
	defer func() { handleSeconds.WithLabelValues(r.Topic).Observe(time.Since(start).Seconds()) }()

	for wait := 100 * time.Millisecond; ; wait = min(2*wait, 5*time.Second) {
		err := handle(ctx, r.Value)
		if err != nil {
			failures.WithLabelValues(r.Topic).Inc()
			span.RecordError(err)
			span.SetStatus(codes.Error, "handler failed")
		}
		poison := errors.Is(err, ErrPoison)
		if poison {
			log.ErrorContext(ctx, "moving record to dead-letter topic", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err)
			err = cl.ProduceSync(ctx, &kgo.Record{
				Topic: DeadLetter(r.Topic), Key: r.Key, Value: r.Value,
				Headers: append(r.Headers, kgo.RecordHeader{Key: "error", Value: []byte(err.Error())}),
			}).FirstErr()
		}
		if err == nil {
			if poison {
				deadLetters.WithLabelValues(r.Topic).Inc()
			}
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.WarnContext(ctx, "retrying record", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}
