package realtime

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"slices"
)

// Presence is the join feature that makes a joined socket a presence member: its key from config.presence.key, else a random one made here, and
// presence_state after the join's reply when it asked for presence and may read it.
var Presence = JoinFeature{Refusal: presenceRefusal, Joined: presenceJoined}

func readsPresence(grant Grant) bool  { return slices.Contains(grant.Read, ExtensionPresence) }
func writesPresence(grant Grant) bool { return slices.Contains(grant.Write, ExtensionPresence) }

// presenceJoined runs with the session's lock held, after the join's reply is queued.
func presenceJoined(joined JoinedChannel) {
	config, _ := presenceConfigOf(joined.Config)
	key := config.Presence.Key
	if key == "" {
		key = rand.Text()
	}
	s := joined.Session
	state := s.deps.Channels.presence.join(joined.Key, &member{session: s, key: key, enabled: config.Presence.Enabled})
	if config.Presence.Enabled && readsPresence(joined.Grant) {
		frame := presenceFrame(EventPresenceState, state)
		frame.Topic, frame.JoinRef = joined.Key.Topic, joined.JoinRef
		s.enqueue(frame)
	}
}

// presence answers a track or untrack on a joined channel: a refusal is replied and the
// socket stays open; an ok reply comes before the change reaches the members.
func (s *Session) presence(_ context.Context, in Frame) {
	joined, body, code := s.admitPresence(in)
	if code != "" {
		s.send(refuse(in, code))
		return
	}
	channel := keyOf(in.Topic, &joined)
	registry := s.deps.Channels.presence
	if body.Event == PresenceUntrack {
		s.send(replyTo(in, ReplyOK, emptyPayload))
		registry.untrack(channel, s)
		return
	}
	state, code := s.trackable(joined, body.Payload)
	if code != "" {
		s.send(refuse(in, code))
		return
	}
	s.send(replyTo(in, ReplyOK, emptyPayload))
	current, turnedOn := registry.track(channel, s, state)
	if turnedOn {
		s.deliverPresence(channel, presenceFrame(EventPresenceState, current))
	}
}

// admitPresence checks the frame's shape and spends one of the socket's messages and one
// of its presence calls, which every call counts, refused or not. Both are the socket's, so leaving and joining again gives it none back.
func (s *Session) admitPresence(in Frame) (channel, presenceBody, string) {
	joined, isJoined := s.channelOf(in.Topic)
	var body presenceBody
	isPresence := isJoined && json.Unmarshal(in.Payload, &body) == nil && body.Type == EventPresence &&
		slices.Contains(presenceOperations, body.Event)
	if !isPresence {
		return channel{}, presenceBody{}, codeEventInvalid
	}
	if !s.takeSend() {
		return channel{}, presenceBody{}, codeTooManyMessages
	}
	if !s.takePresenceCall() || !s.takeShared(ratePresence) {
		return channel{}, presenceBody{}, codeTooManyPresenceEvents
	}
	return joined, body, ""
}

func (s *Session) takePresenceCall() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.presenceCalls.take(s.deps.Now(), s.deps.Settings)
}

// trackable is the track's state, or its refusal: a private channel's policies must let the
// caller write presence, and the payload must fit the server's caps.
func (s *Session) trackable(joined channel, payload json.RawMessage) (meta, string) {
	if !writesPresence(joined.grant) {
		return nil, codeChannelAccessDenied
	}
	return metaOf(payload, s.deps.Settings)
}

// deliverPresence queues a presence frame on key's topic while the socket is still joined to
// that very channel and its grant, as it stands now, lets it read presence.
func (s *Session) deliverPresence(key ChannelKey, frame Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[key.Topic]
	isReceiver := joined != nil && joined.private == key.Private && readsPresence(joined.grant)
	if !isReceiver {
		return
	}
	frame.Topic = key.Topic
	frame.JoinRef = joined.joinRef
	s.enqueue(frame)
}
