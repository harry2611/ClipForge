package live

import (
	"context"
	"errors"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
)

func TestHub(t *testing.T) {
	h := NewHub()
	send := func(owner string, version int64) {
		b, err := proto.Marshal(&eventsv1.ClipChanged{ClipId: "c", OwnerId: owner, Version: version, Status: clipv1.ClipStatus_CLIP_STATUS_READY})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Apply(context.Background(), b); err != nil {
			t.Fatal(err)
		}
	}
	mine, cancel, err := h.Subscribe("me")
	if err != nil {
		t.Fatal(err)
	}
	send("someone else", 1)
	send("me", 2)
	if u := <-mine; u != (Update{"c", "ready", 2}) {
		t.Fatalf("got %+v", u)
	}

	// A reader that stops reading is cut off, and does not block the sender.
	for i := range int64(buffer + 5) {
		send("me", i)
	}
	n := 0
	for range mine {
		n++
	}
	if n != buffer {
		t.Fatalf("read %d before the channel closed, want %d", n, buffer)
	}
	cancel() // must not close it twice
	if len(h.subs) != 0 {
		t.Fatal("subscription leaked")
	}

	for range maxPerUser {
		if _, _, err := h.Subscribe("me"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := h.Subscribe("me"); !errors.Is(err, ErrTooMany) {
		t.Fatalf("got %v", err)
	}
}

func TestHubConcurrency(t *testing.T) {
	h := NewHub()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				ch, cancel, err := h.Subscribe("me")
				if err != nil {
					t.Error(err)
					return
				}
				h.publish("me", Update{})
				<-ch
				cancel()
			}
		})
	}
	wg.Wait()
	if len(h.subs) != 0 {
		t.Fatal("subscription leaked")
	}
}
