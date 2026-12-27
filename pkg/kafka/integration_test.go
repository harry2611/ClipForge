//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"

	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/telemetry"
)

func TestPublishAndConsume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := c.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second call must accept existing topics
		if err := EnsureTopics(ctx, broker, "t"); err != nil {
			t.Fatal(err)
		}
	}
	producer, err := NewClient(broker)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	var events []outbox.Event
	for i := range 20 {
		events = append(events, outbox.Event{ID: uuid.New(), Topic: "t", Key: "same", Payload: fmt.Append(nil, i)})
	}
	events[5].Payload = []byte("poison")
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	events[19].Traceparent = parent
	if err := (Publisher{producer}).Publish(ctx, events); err != nil {
		t.Fatal(err)
	}

	// consume runs handle in a new group member until it calls stop.
	consume := func(topic string, handle func(stop func(), v string) error) {
		t.Helper()
		cl, err := NewConsumer(broker, "g-"+topic, topic)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		cctx, stop := context.WithCancel(ctx)
		defer stop()
		Consume(cctx, cl, slog.New(slog.DiscardHandler), func(ctx context.Context, v []byte) error {
			// With tracing off, a span is the same as its parent.
			if tp := telemetry.Traceparent(ctx); string(v) == "19" && tp != parent {
				t.Errorf("trace not continued: %q", tp)
			}
			return handle(stop, string(v))
		})
	}

	// A member that dies before finishing its batch commits nothing.
	var got []string
	consume("t", func(stop func(), v string) error {
		got = append(got, v)
		if len(got) == 3 {
			stop()
			return errors.New("crash")
		}
		return nil
	})
	if len(got) != 3 {
		t.Fatalf("first member saw %v", got)
	}

	// So the next member sees everything, in order, with a retry for "7".
	got = nil
	failed := false
	consume("t", func(stop func(), v string) error {
		switch {
		case v == "poison":
			return fmt.Errorf("%w: test", ErrPoison)
		case v == "7" && !failed:
			failed = true
			return errors.New("temporary")
		}
		got = append(got, v)
		if v == "19" {
			stop()
		}
		return nil
	})
	want := 0
	for _, v := range got {
		if want == 5 {
			want++
		}
		if v != fmt.Sprint(want) {
			t.Fatalf("out of order: %v", got)
		}
		want++
	}
	if want != 20 || !failed {
		t.Fatalf("got %v, retried %v", got, failed)
	}

	consume(DeadLetter("t"), func(stop func(), v string) error {
		if v != "poison" {
			t.Errorf("dead letter %q", v)
		}
		stop()
		return nil
	})
	if ctx.Err() != nil {
		t.Fatal("timed out")
	}
}
