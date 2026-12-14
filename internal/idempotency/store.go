// Package idempotency remembers which webhook events were already delivered,
// so a provider retry never reaches the downstream service twice.
package idempotency

import (
	"sync"
	"time"
)

// Store is a concurrency-safe in-memory set of event IDs with expiry.
type Store struct {
	mu      sync.Mutex
	ttl     time.Duration
	seen    map[string]time.Time // id -> expiry
	pending map[string]struct{}
	now     func() time.Time
}

// New returns a store that forgets an event ID after ttl.
func New(ttl time.Duration) *Store {
	return &Store{
		ttl:     ttl,
		seen:    make(map[string]time.Time),
		pending: make(map[string]struct{}),
		now:     time.Now,
	}
}

// Begin claims an event ID for processing. It returns false when the event was
// already delivered or another request is processing it right now.
func (s *Store) Begin(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if exp, ok := s.seen[id]; ok {
		if now.Before(exp) {
			return false
		}
		delete(s.seen, id)
	}
	if _, busy := s.pending[id]; busy {
		return false
	}
	s.pending[id] = struct{}{}
	return true
}

// Done records the outcome of a claimed event. A delivered event is remembered
// for the TTL; a failed one is released so the provider's retry can try again.
func (s *Store) Done(id string, delivered bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, id)
	if delivered {
		s.seen[id] = s.now().Add(s.ttl)
	}
}

// Sweep drops expired entries. Call it periodically.
func (s *Store) Sweep() int {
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
	return n
}

// Len reports how many delivered IDs are remembered.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}
