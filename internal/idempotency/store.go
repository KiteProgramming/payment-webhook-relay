// Package idempotency remembers which webhook events were already delivered, so
// a provider's retry is not forwarded again. With a journal file the memory
// survives a restart.
package idempotency

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Claim is the answer to "may I deliver this event?".
type Claim int

const (
	// Claimed means the caller owns the event and must report back with Done.
	Claimed Claim = iota
	// InFlight means another request is delivering the event right now. Its
	// outcome is unknown, so the provider must not be told that all is well.
	InFlight
	// Delivered means the event already reached the downstream service.
	Delivered
)

// Store is a concurrency-safe set of delivered event IDs with expiry.
type Store struct {
	mu      sync.Mutex
	ttl     time.Duration
	seen    map[string]time.Time // id -> expiry
	pending map[string]struct{}
	now     func() time.Time

	path string   // empty when the store is memory only
	file *os.File // the journal, open for appending
}

var errNotOpen = errors.New("journal is not open")

// record is one journal line.
type record struct {
	ID      string    `json:"id"`
	Expires time.Time `json:"expires"`
}

// New returns a memory-only store that forgets an event ID after ttl. It starts
// empty after every restart.
func New(ttl time.Duration) *Store {
	return &Store{
		ttl:     ttl,
		seen:    make(map[string]time.Time),
		pending: make(map[string]struct{}),
		now:     time.Now,
	}
}

// Open returns a store backed by the journal at path, creating it if needed and
// loading the IDs that have not expired. It also reports how many unreadable
// lines it skipped, which a crash in the middle of a write can leave behind.
// The journal belongs to one process at a time.
func Open(path string, ttl time.Duration) (s *Store, skipped int, err error) {
	s = New(ttl)
	s.path = path
	if skipped, err = s.load(); err != nil {
		return nil, 0, err
	}
	// Rewriting drops expired and unreadable lines before new ones are added.
	if err = s.compact(); err != nil {
		return nil, 0, err
	}
	return s, skipped, nil
}

// Begin claims an event ID for processing.
func (s *Store) Begin(id string) Claim {
	s.mu.Lock()
	defer s.mu.Unlock()
	if exp, ok := s.seen[id]; ok {
		if s.now().Before(exp) {
			return Delivered
		}
		delete(s.seen, id)
	}
	if _, busy := s.pending[id]; busy {
		return InFlight
	}
	s.pending[id] = struct{}{}
	return Claimed
}

// Done records the outcome of a claimed event. A delivered event is remembered
// for the TTL; a failed one is released so the provider's retry can try again.
// An error means the journal could not be written: the event is still remembered
// in memory, but a restart would forget it.
func (s *Store) Done(id string, delivered bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, id)
	if !delivered {
		return nil
	}
	exp := s.now().Add(s.ttl)
	s.seen[id] = exp
	if s.path == "" {
		return nil
	}
	if s.file == nil {
		return errNotOpen
	}
	line, err := encode(id, exp)
	if err != nil {
		return err
	}
	if _, err := s.file.Write(line); err != nil {
		return err
	}
	return s.file.Sync()
}

// Sweep drops expired entries and shrinks the journal. Call it periodically.
func (s *Store) Sweep() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	n := 0
	for id, exp := range s.seen {
		if !now.Before(exp) {
			delete(s.seen, id)
			n++
		}
	}
	if n == 0 || s.path == "" {
		return n, nil
	}
	return n, s.compact()
}

// Len reports how many delivered IDs are remembered.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

// Close releases the journal. A memory-only store has nothing to release.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// load reads the journal into memory and counts the lines it cannot read.
func (s *Store) load() (skipped int, err error) {
	f, err := os.Open(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	now := s.now()
	r := bufio.NewReader(f)
	for {
		line, readErr := r.ReadBytes('\n')
		if line = bytes.TrimSpace(line); len(line) > 0 {
			var rec record
			if json.Unmarshal(line, &rec) != nil || rec.ID == "" {
				skipped++
			} else if now.Before(rec.Expires) {
				s.seen[rec.ID] = rec.Expires
			}
		}
		if errors.Is(readErr, io.EOF) {
			return skipped, nil
		}
		if readErr != nil {
			return skipped, readErr
		}
	}
}

// compact replaces the journal with the IDs currently in memory. The new file is
// complete on disk before it takes the old one's place, so a crash leaves one or
// the other, never half of each.
func (s *Store) compact() error {
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(s.path)+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // does nothing once the rename has succeeded

	w := bufio.NewWriter(tmp)
	for id, exp := range s.seen {
		line, err := encode(id, exp)
		if err != nil {
			tmp.Close()
			return err
		}
		if _, err := w.Write(line); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := errors.Join(w.Flush(), tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if s.file != nil {
		_ = s.file.Close() // Windows cannot replace a file that is still open
		s.file = nil
	}
	renameErr := os.Rename(tmp.Name(), s.path)
	if renameErr == nil {
		syncDir(dir)
	}
	// Reopen even when the rename failed: the old journal is still there and
	// still correct, only longer than it needs to be.
	f, err := os.OpenFile(s.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return errors.Join(renameErr, err)
	}
	s.file = f
	return renameErr
}

// encode starts each record on a new line, so a write that was cut short damages
// only itself and not the record that follows it.
func encode(id string, exp time.Time) ([]byte, error) {
	b, err := json.Marshal(record{ID: id, Expires: exp})
	if err != nil {
		return nil, err
	}
	return append([]byte{'\n'}, b...), nil
}

// syncDir makes a rename durable. Not every platform can sync a directory, and
// there the rename is simply as durable as the platform makes it.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
