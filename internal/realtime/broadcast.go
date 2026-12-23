package realtime

import (
	"context"
	"encoding/json"
	"slices"
)

// broadcastBody is a broadcast's payload on the wire, both ways: its type, always broadcast, the sender's event name and its payload.
type broadcastBody struct {
	Type    Event           `json:"type"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

// Message is one broadcast admitted for a channel, its payload as every socket gets it.
type Message struct {
	Key     ChannelKey
	Event   string
	Payload json.RawMessage
}

func (m Message) frame() Frame {
	payload, _ := json.Marshal(broadcastBody{Type: EventBroadcast, Event: m.Event, Payload: m.Payload})
	return Frame{Event: EventBroadcast, Payload: payload}
}

// admitMessage is the message as it will be sent, or its refusal. The cap is checked on the
// payload as encoding/json writes it (compacted, <, > and & escaped), the bytes
// every socket's writer sends, so escaping cannot carry a payload past the cap.
func (s Settings) admitMessage(key ChannelKey, event string, payload json.RawMessage) (Message, string) {
	if !broadcastEventName(event, s.BroadcastEventMaxLength) {
		return Message{}, codeEventNameInvalid
	}
	sent, err := json.Marshal(payload)
	if err != nil {
		return Message{}, codeEventInvalid
	}
	if int64(len(sent)) > s.MaxBroadcastPayloadBytes {
		return Message{}, codePayloadTooLarge
	}
	return Message{Key: key, Event: event, Payload: sent}, ""
}

func writable(grant Grant) bool { return slices.Contains(grant.Write, ExtensionBroadcast) }

// receivesBroadcast: the channel's grant lets its socket read broadcast.
func receivesBroadcast(grant Grant) bool { return slices.Contains(grant.Read, ExtensionBroadcast) }

// broadcast sends a message to every other socket joined to the channel, and to the sender
// with self; a refusal is replied and the socket stays open, an ok reply only with ack.
func (s *Session) broadcast(_ context.Context, in Frame) {
	joined, message, code := s.admitBroadcast(in)
	if code != "" {
		s.send(refuse(in, code))
		return
	}
	skip := s
	if joined.self {
		skip = nil
	}
	s.deps.Channels.Publish(message.Key, message.frame(), skip)
	if joined.ack {
		s.send(replyTo(in, ReplyOK, emptyPayload))
	}
}

// admitBroadcast checks the frame's shape, the channel's write grant (a private channel's
// policies, judged at join or the last token refresh), the socket's rate and the message.
func (s *Session) admitBroadcast(in Frame) (channel, Message, string) {
	joined, isJoined := s.channelOf(in.Topic)
	var body broadcastBody
	isBroadcast := isJoined && json.Unmarshal(in.Payload, &body) == nil && body.Type == EventBroadcast
	if !isBroadcast {
		return channel{}, Message{}, codeEventInvalid
	}
	if !writable(joined.grant) {
		return channel{}, Message{}, codeChannelAccessDenied
	}
	if !s.takeSend() || !s.takeShared(rateMessages) {
		return channel{}, Message{}, codeTooManyMessages
	}
	message, code := s.deps.Settings.admitMessage(keyOf(in.Topic, &joined), body.Event, body.Payload)
	if code != "" {
		return channel{}, Message{}, code
	}
	return joined, message, ""
}

func (s *Session) channelOf(topic string) (channel, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[topic]
	if joined == nil {
		return channel{}, false
	}
	return *joined, true
}

func (s *Session) takeSend() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sends.take(s.deps.Now(), 1)
}
