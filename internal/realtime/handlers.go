package realtime

import "context"

// route is how the session answers one client event: on the connection topic or a channel
// topic, and whether that channel must be joined first.
type route struct {
	onConnection bool
	needsJoined  bool
	handle       func(s *Session, ctx context.Context, in Frame)
}

// routes answer each event a client may send.
var routes = map[Event]route{
	EventHeartbeat:   {onConnection: true, handle: (*Session).heartbeat},
	EventJoin:        {handle: (*Session).join},
	EventLeave:       {needsJoined: true, handle: (*Session).leave},
	EventAccessToken: {needsJoined: true, handle: (*Session).refreshToken},
	EventBroadcast:   {needsJoined: true, handle: (*Session).broadcast},
	EventPresence:    {needsJoined: true, handle: (*Session).presence},
}

// answer routes in: an event that is unknown, or on the wrong kind of topic, is refused; so
// is any but a join on a channel not joined.
func (s *Session) answer(ctx context.Context, in Frame) {
	event, known := routes[in.Event]
	isRouted := known && event.onConnection == (in.Topic == ConnectionTopic)
	if !isRouted {
		s.send(refuse(in, codeEventInvalid))
		return
	}
	if event.needsJoined && s.joined(in.Topic) == nil {
		s.send(refuse(in, codeChannelNotJoined))
		return
	}
	event.handle(s, ctx, in)
}

func (s *Session) heartbeat(_ context.Context, in Frame) {
	s.send(replyTo(in, ReplyOK, emptyPayload))
}

func (s *Session) leave(_ context.Context, in Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[in.Topic]
	if joined == nil {
		return
	}
	if !s.enqueue(replyTo(in, ReplyOK, emptyPayload)) || !s.enqueue(closeOf(in.Topic, joined.joinRef)) {
		return
	}
	s.removeChannel(in.Topic, joined)
}

// refreshToken takes a fresh token for the socket's user: verified as on a join, the same user, its expiry the socket's from now.
// New claims have every private channel judged again under them, once: a client sends the
// same token on each of its channels. Each refresh
// spends one of the socket's and the server's messages before its token is verified, so a
// flood of refreshes cannot turn into a flood of token checks.
func (s *Session) refreshToken(ctx context.Context, in Frame) {
	if !s.takeSend() || !s.takeShared(rateMessages) {
		s.send(refuse(in, codeTooManyMessages))
		return
	}
	token, err := accessTokenOf(in.Payload)
	if err != nil || token == "" {
		s.send(refuse(in, codeUserTokenInvalid))
		return
	}
	previous := s.currentUser()
	if code := s.authenticate(ctx, token); code != "" {
		s.send(refuse(in, code))
		return
	}
	if hasNewClaims(previous, s.currentUser()) {
		s.regrant(ctx)
	}
	s.send(replyTo(in, ReplyOK, emptyPayload))
}

// regrant asks the policies again for each joined private channel as the socket's user now
// is: a channel the new claims may still read takes its new grant, any other is closed
// with its refusal. All of them spend one of the socket's regrants, so a socket may hold
// more channels than it may join in a second, and each spends one of the server's joins; a
// channel past them is closed realtime_too_many_joins, to be joined again, rather than left
// on its old claims.
func (s *Session) regrant(ctx context.Context) {
	topics := s.privateTopics()
	if len(topics) == 0 {
		return
	}
	mayJudge := s.takeRegrant()
	for _, topic := range topics {
		if !mayJudge || !s.takeShared(rateJoins) {
			s.applyGrant(topic, Grant{}, codeTooManyJoins)
			continue
		}
		grant, code := readableGrant(ctx, s.grantRequest(nameOf(topic), true))
		s.applyGrant(topic, grant, code)
	}
}

func (s *Session) takeRegrant() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.regrants.take(s.deps.Now(), 1)
}

func (s *Session) privateTopics() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var topics []string
	for topic, joined := range s.channels {
		if joined.private {
			topics = append(topics, topic)
		}
	}
	return topics
}

// applyGrant takes a channel's new grant; a refused channel loses its grant and leaves
// the registry whether or not its close could be queued (a full queue closes the socket),
// the close stamped on the channel's sequence before it goes.
func (s *Session) applyGrant(topic string, grant Grant, code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[topic]
	if joined == nil || !joined.private {
		return
	}
	if code == "" {
		joined.grant = grant
		return
	}
	joined.grant = Grant{}
	s.enqueue(closeRefused(topic, joined.joinRef, code))
	s.removeChannel(topic, joined)
}
