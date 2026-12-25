package selector

import (
	"sync"
	"testing"
	"time"
)

func TestStreamEventString(t *testing.T) {
	for event, want := range map[StreamEvent]string{
		StreamEventNone:    "none",
		StreamEventOpened:  "opened",
		StreamEventHealthy: "healthy",
		StreamEventClosed:  "closed",
		StreamEvent(200):   "unknown",
	} {
		if got := event.String(); got != want {
			t.Fatalf("StreamEvent(%d).String() = %q, want %q", event, got, want)
		}
	}
	if StreamEventNone != 0 {
		t.Fatalf("StreamEventNone = %d, want the zero value", StreamEventNone)
	}
}

func TestNextStreamIDIsMonotonicAndUnique(t *testing.T) {
	first := NextStreamID()
	if first == 0 {
		t.Fatal("NextStreamID() returned 0, want a non-zero ID")
	}
	second := NextStreamID()
	if second != first+1 {
		t.Fatalf("consecutive NextStreamID() = %d then %d, want an increment of 1", first, second)
	}

	// 并发取号不得重复：所有 ID 互不相同，且整体连续。
	const workers, perWorker = 8, 200
	var mu sync.Mutex
	seen := make(map[uint64]struct{}, workers*perWorker)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]uint64, 0, perWorker)
			for range perWorker {
				local = append(local, NextStreamID())
			}
			mu.Lock()
			for _, id := range local {
				if _, dup := seen[id]; dup {
					t.Errorf("NextStreamID() handed out the duplicate ID %d", id)
				}
				seen[id] = struct{}{}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	// 并发发出的 ID 紧接在前面两次调用之后，且整体连续无空洞。
	var lowest, highest uint64
	for id := range seen {
		if lowest == 0 || id < lowest {
			lowest = id
		}
		if id > highest {
			highest = id
		}
	}
	if lowest != second+1 || highest-lowest != workers*perWorker-1 {
		t.Fatalf("concurrent IDs span [%d, %d] over %d IDs, want a consecutive range starting at %d", lowest, highest, len(seen), second+1)
	}
}

func TestNextStreamIDDoesNotAllocate(t *testing.T) {
	if got := testing.AllocsPerRun(1000, func() { NextStreamID() }); got != 0 {
		t.Fatalf("NextStreamID allocates %v objects per call, want 0", got)
	}
}

func TestStreamAttrKeysCarryTypedValues(t *testing.T) {
	attrs := NewAttrs(
		KeyStreamEvent.Value(StreamEventOpened),
		KeyStreamID.Value(uint64(42)),
		KeyStreamAliveDuration.Value(90*time.Second),
		KeyStreamObservedHeight.Value(uint64(1_000)),
		KeyStreamShortLived.Value(true),
	)
	if attrs.Len() != 5 {
		t.Fatalf("attrs.Len() = %d, want 5", attrs.Len())
	}
	assertAttr(t, attrs, KeyStreamEvent, StreamEventOpened)
	assertAttr(t, attrs, KeyStreamID, uint64(42))
	assertAttr(t, attrs, KeyStreamAliveDuration, 90*time.Second)
	assertAttr(t, attrs, KeyStreamObservedHeight, uint64(1_000))
	assertAttr(t, attrs, KeyStreamShortLived, true)

	for key, want := range map[string]string{
		KeyStreamEvent.Name():          "selector.stream.event",
		KeyStreamID.Name():             "selector.stream.id",
		KeyStreamAliveDuration.Name():  "selector.stream.alive_duration",
		KeyStreamObservedHeight.Name(): "selector.stream.observed_height",
		KeyStreamShortLived.Name():     "selector.stream.short_lived",
	} {
		if key != want {
			t.Fatalf("attr key name = %q, want %q", key, want)
		}
	}
}
