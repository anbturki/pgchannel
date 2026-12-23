package realtime

import "sync"

// ChannelKey names one channel: a public and a private channel of one topic are two.
type ChannelKey struct {
	Topic   string
	Private bool
}

// Channels is the registry of who has joined what: one entry per joined channel of a live
// socket, so it is bounded by the hub's socket cap
// times MaxChannelsPerConnection, and an entry goes with its leave or its socket's end.
type Channels struct {
	mu       sync.RWMutex
	byKey    map[ChannelKey]map[*Session]struct{}
	presence *presences
}

func newChannels() *Channels {
	return &Channels{byKey: map[ChannelKey]map[*Session]struct{}{}, presence: newPresences()}
}

func (c *Channels) subscribe(key ChannelKey, session *Session) {
	c.mu.Lock()
	defer c.mu.Unlock()
	joined := c.byKey[key]
	if joined == nil {
		joined = map[*Session]struct{}{}
		c.byKey[key] = joined
	}
	joined[session] = struct{}{}
}

// unsubscribe also ends the session's presence on the channel, so every way a channel goes
// (leave, rejoin, a refused grant, the socket's end) sends its leave.
func (c *Channels) unsubscribe(key ChannelKey, session *Session) {
	c.presence.forget(key, session)
	c.mu.Lock()
	defer c.mu.Unlock()
	joined := c.byKey[key]
	delete(joined, session)
	if len(joined) == 0 {
		delete(c.byKey, key)
	}
}

// Publish queues frame on every socket joined to key but skip, each through its own queue:
// a socket that does not keep up is closed with send_queue_full, never waited on.
func (c *Channels) Publish(key ChannelKey, frame Frame, skip *Session) {
	for _, session := range c.joinedTo(key) {
		if session != skip {
			session.deliver(key, frame)
		}
	}
}

func (c *Channels) joinedTo(key ChannelKey) []*Session {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sessions := make([]*Session, 0, len(c.byKey[key]))
	for session := range c.byKey[key] {
		sessions = append(sessions, session)
	}
	return sessions
}
