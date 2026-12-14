package idempotency

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBeginDone(t *testing.T) {
	now := time.Unix(0, 0)
	s := New(time.Hour)
	s.now = func() time.Time { return now }

	if !s.Begin("a") {
		t.Fatal("first claim should succeed")
	}
	if s.Begin("a") {
		t.Fatal("in-flight event must not be claimed twice")
	}
	s.Done("a", false)
	if !s.Begin("a") {
		t.Fatal("failed delivery must be retryable")
	}
	s.Done("a", true)
	if s.Begin("a") {
		t.Fatal("delivered event must be deduplicated")
	}
	now = now.Add(2 * time.Hour)
	if !s.Begin("a") {
		t.Fatal("expired event should be claimable again")
	}
}

func TestSweep(t *testing.T) {
	now := time.Unix(0, 0)
	s := New(time.Minute)
	s.now = func() time.Time { return now }
	for _, id := range []string{"a", "b"} {
		s.Begin(id)
		s.Done(id, true)
	}
	now = now.Add(2 * time.Minute)
	if n := s.Sweep(); n != 2 || s.Len() != 0 {
		t.Fatalf("swept %d, left %d", n, s.Len())
	}
}

func TestConcurrentClaims(t *testing.T) {
	s := New(time.Hour)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.Begin("evt") {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d goroutines claimed the same event", wins.Load())
	}
}
