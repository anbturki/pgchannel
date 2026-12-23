package realtime

import "sync"

// member is one socket joined to a channel, as presence sees it: its presence key, whether
// it receives presence and what it tracks (nil while it tracks nothing). Its calls are
// counted on the Session, so a leave and a rejoin do not reset them.
type member struct {
	session *Session
	key     string
	enabled bool
	state   meta
}

// delivery is one presence frame for the members it was made for.
type delivery struct {
	channel ChannelKey
	frame   Frame
	to      []*member
}

// presences is the server's presence state: held in memory by this server alone, one member per joined channel of a live socket, so it is bounded as
// Channels is. Every change is queued in order and sent by one flusher that holds no lock
// while it delivers, since a change can come from a session holding its own lock (a leave
// on close) and two sessions must never wait on each other's.
type presences struct {
	mu       sync.Mutex
	byKey    map[ChannelKey]map[*Session]*member
	pending  []delivery
	flushing bool
}

func newPresences() *presences {
	return &presences{byKey: map[ChannelKey]map[*Session]*member{}}
}

// join adds a member and answers the channel's state as it now is.
func (p *presences) join(channel ChannelKey, joined *member) presenceEntries {
	p.mu.Lock()
	defer p.mu.Unlock()
	members := p.byKey[channel]
	if members == nil {
		members = map[*Session]*member{}
		p.byKey[channel] = members
	}
	members[joined.session] = joined
	return stateOf(members)
}

// forget removes a session's member of channel, its tracked state sent as a leave.
func (p *presences) forget(channel ChannelKey, session *Session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	members := p.byKey[channel]
	left := members[session]
	if left == nil {
		return
	}
	delete(members, session)
	if len(members) == 0 {
		delete(p.byKey, channel)
	}
	if left.state != nil {
		p.queue(channel, presenceDiff{Leaves: entriesOf(left.key, left.state)})
	}
}

// track sets the member's state and sends the change; a state equal to the one tracked
// sends nothing. It answers the channel's state when this track turned presence on for a
// member that had not asked for it at join, which then receives it.
func (p *presences) track(channel ChannelKey, session *Session, state meta) (presenceEntries, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tracking := p.byKey[channel][session]
	if tracking == nil || sameState(tracking.state, state) {
		return nil, false
	}
	diff := presenceDiff{Joins: entriesOf(tracking.key, state), Leaves: presenceEntries{}}
	if tracking.state != nil {
		diff.Leaves = entriesOf(tracking.key, tracking.state)
	}
	tracking.state = state
	turnedOn := !tracking.enabled
	tracking.enabled = true
	p.queue(channel, diff)
	if !turnedOn {
		return nil, false
	}
	return stateOf(p.byKey[channel]), true
}

// untrack clears the member's state and sends it as a leave.
func (p *presences) untrack(channel ChannelKey, session *Session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tracking := p.byKey[channel][session]
	if tracking == nil || tracking.state == nil {
		return
	}
	left := tracking.state
	tracking.state = nil
	p.queue(channel, presenceDiff{Joins: presenceEntries{}, Leaves: entriesOf(tracking.key, left)})
}

// queue sends diff to every member that receives presence now; the caller holds mu.
func (p *presences) queue(channel ChannelKey, diff presenceDiff) {
	if diff.Joins == nil {
		diff.Joins = presenceEntries{}
	}
	var to []*member
	for _, joined := range p.byKey[channel] {
		if joined.enabled {
			to = append(to, joined)
		}
	}
	if len(to) == 0 {
		return
	}
	p.pending = append(p.pending, delivery{channel: channel, frame: presenceFrame(EventPresenceDiff, diff), to: to})
	if !p.flushing {
		p.flushing = true
		go p.flush()
	}
}

// flush sends the queued deliveries in order until none is left, each to the members
// still joined as they were when it was made.
func (p *presences) flush() {
	for {
		next, ok := p.next()
		if !ok {
			return
		}
		for _, joined := range next.to {
			joined.session.deliverPresence(next.channel, next.frame)
		}
	}
}

func (p *presences) next() (delivery, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pending) == 0 {
		p.flushing = false
		return delivery{}, false
	}
	next := p.pending[0]
	p.pending[0] = delivery{}
	p.pending = p.pending[1:]
	current := next.to[:0]
	for _, joined := range next.to {
		if p.byKey[next.channel][joined.session] == joined {
			current = append(current, joined)
		}
	}
	next.to = current
	return next, true
}

// stateOf is presence_state: every tracked key with its metas; the caller holds mu.
func stateOf(members map[*Session]*member) presenceEntries {
	state := presenceEntries{}
	for _, joined := range members {
		if joined.state == nil {
			continue
		}
		entry := state[joined.key]
		entry.Metas = append(entry.Metas, joined.state)
		state[joined.key] = entry
	}
	return state
}
