package realtime

import (
	"context"
	"errors"
	"sync"
)

// Closer ends one socket with a reason; it may be called from any goroutine.
type Closer interface {
	Close(reason CloseReason)
}

var (
	ErrDraining           = errors.New("realtime: draining")
	ErrTooManyConnections = errors.New("realtime: too many connections")
)

// Hub holds the live sockets so a drain can close them all: once draining it admits none,
// tells each open socket to reconnect, and waits for every one to finish. The socket cap
// matters because a publishable key is public.
type Hub struct {
	maxConnections int64
	// maxPublishable leaves the last tenth of maxConnections to secret keys.
	maxPublishable int64
	mu             sync.Mutex
	sockets        map[*admitted]struct{}
	draining       bool
	open           sync.WaitGroup
	channels       *Channels
}

type admitted struct{ closer Closer }

func NewHub(maxConnections int64) *Hub {
	return &Hub{maxConnections: maxConnections, maxPublishable: maxConnections - maxConnections/10, sockets: map[*admitted]struct{}{}, channels: newChannels()}
}

// Channels is the registry every socket joins its channels in.
func (h *Hub) Channels() *Channels { return h.channels }

// Admit holds a socket until its release is called; ErrDraining while draining,
// ErrTooManyConnections past the cap.
func (h *Hub) Admit(closer Closer, server bool) (release func(), err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.draining {
		return nil, ErrDraining
	}
	limit := h.maxPublishable
	if server {
		limit = h.maxConnections
	}
	if int64(len(h.sockets)) >= limit {
		return nil, ErrTooManyConnections
	}
	entry := &admitted{closer: closer}
	h.sockets[entry] = struct{}{}
	h.open.Add(1)
	var once sync.Once
	return func() { once.Do(func() { h.release(entry) }) }, nil
}

func (h *Hub) release(entry *admitted) {
	h.mu.Lock()
	delete(h.sockets, entry)
	h.mu.Unlock()
	h.open.Done()
}

// Draining reports whether a drain has begun: readiness answers not ready from then.
func (h *Hub) Draining() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.draining
}

// Drain refuses new sockets, closes every open one with CloseDraining and waits until
// each has released or ctx ends, whichever is first; ctx's error says which.
func (h *Hub) Drain(ctx context.Context) error {
	h.mu.Lock()
	h.draining = true
	open := make([]Closer, 0, len(h.sockets))
	for entry := range h.sockets {
		open = append(open, entry.closer)
	}
	h.mu.Unlock()
	for _, closer := range open {
		closer.Close(CloseDraining)
	}
	released := make(chan struct{})
	go func() {
		h.open.Wait()
		close(released)
	}()
	select {
	case <-released:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
