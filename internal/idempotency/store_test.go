package idempotency

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBeginDone(t *testing.T) {
	now := time.Unix(0, 0)
	s := New(time.Hour)
	s.now = func() time.Time { return now }

	if s.Begin("a") != Claimed {
		t.Fatal("first claim should succeed")
	}
	if s.Begin("a") != InFlight {
		t.Fatal("an event being delivered must be reported as in flight, not as delivered")
	}
	s.Done("a", false)
	if s.Begin("a") != Claimed {
		t.Fatal("failed delivery must be retryable")
	}
	s.Done("a", true)
	if s.Begin("a") != Delivered {
		t.Fatal("delivered event must be deduplicated")
	}
	now = now.Add(2 * time.Hour)
	if s.Begin("a") != Claimed {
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
	if n, err := s.Sweep(); n != 2 || err != nil || s.Len() != 0 {
		t.Fatalf("swept %d, left %d, err %v", n, s.Len(), err)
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
			if s.Begin("evt") == Claimed {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d goroutines claimed the same event", wins.Load())
	}
}

func open(t *testing.T, path string, wantSkipped int) *Store {
	t.Helper()
	s, skipped, err := Open(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if skipped != wantSkipped {
		t.Fatalf("skipped %d lines, want %d", skipped, wantSkipped)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func deliver(t *testing.T, s *Store, id string, ok bool) {
	t.Helper()
	if s.Begin(id) != Claimed {
		t.Fatalf("%s should be claimable", id)
	}
	if err := s.Done(id, ok); err != nil {
		t.Fatal(err)
	}
}

func TestJournalSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delivered.jsonl")
	s := open(t, path, 0)
	deliver(t, s, "sent", true)
	deliver(t, s, "failed", false)
	s.Begin("interrupted") // the process stops before this one finishes
	s.Close()

	s = open(t, path, 0)
	if got := s.Begin("sent"); got != Delivered {
		t.Fatalf("delivered event forgotten after a restart: %v", got)
	}
	for _, id := range []string{"failed", "interrupted"} {
		if got := s.Begin(id); got != Claimed {
			t.Fatalf("%s must be deliverable after a restart: %v", id, got)
		}
	}
}

func TestJournalSurvivesTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delivered.jsonl")
	s := open(t, path, 0)
	deliver(t, s, "before", true)
	// Half a record, as a full disk or a power cut would leave it.
	if _, err := s.file.WriteString("\n{\"id\":\"to"); err != nil {
		t.Fatal(err)
	}
	deliver(t, s, "after", true)
	s.Close()

	s = open(t, path, 1)
	for _, id := range []string{"before", "after"} {
		if s.Begin(id) != Delivered {
			t.Fatalf("%s was lost with the damaged line", id)
		}
	}
	s.Close()
	open(t, path, 0) // the damaged line is gone after the first clean start
}

func TestSweepShrinksJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delivered.jsonl")
	s := open(t, path, 0)
	now := time.Now()
	s.now = func() time.Time { return now }
	deliver(t, s, "old", true)
	now = now.Add(2 * time.Hour)
	deliver(t, s, "new", true)
	if n, err := s.Sweep(); n != 1 || err != nil {
		t.Fatalf("swept %d, err %v", n, err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(b); strings.Contains(got, `"old"`) || !strings.Contains(got, `"new"`) {
		t.Fatalf("journal after the sweep: %s", got)
	}
	deliver(t, s, "later", true) // still writable after being replaced
	s.Close()
	if s = open(t, path, 0); s.Len() != 2 {
		t.Fatalf("%d events after reopening, want 2", s.Len())
	}
}

func TestDoneReportsUnwrittenJournal(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "delivered.jsonl"), 0)
	s.Begin("a")
	s.Close()
	if s.Done("a", true) == nil {
		t.Fatal("a delivery that was not saved must be reported")
	}
	if s.Begin("a") != Delivered {
		t.Fatal("it must still be remembered in memory")
	}
}
