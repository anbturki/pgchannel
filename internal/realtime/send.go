package realtime

import (
	"context"
	"encoding/json"
	"time"
)

// BatchMessage is one entry of an HTTP send: the
// channel's name without the topic prefix, the event, the payload, and its privacy.
type BatchMessage struct {
	Topic   string          `json:"topic"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
	Private bool            `json:"private"`
}

// Batch is one HTTP send: who sends it and its messages, all refused or all sent.
type Batch struct {
	Caller   Caller
	Messages []BatchMessage
}

// Sender sends HTTP broadcasts on the server's channels.
type Sender struct {
	Settings Settings
	Channels *Channels
	Access   ChannelAccess
	Rates    *Rates
	Now      func() time.Time
}

// Send checks every message, then sends them all: the first refusal's code, "" once sent.
// The rate is counted before any policy is asked, so a refused sender causes no check.
func (s Sender) Send(ctx context.Context, batch Batch) string {
	count := len(batch.Messages)
	if count == 0 {
		return codeBadRequest
	}
	if int64(count) > s.Settings.MaxBatchMessages {
		return codeBatchTooLarge
	}
	if !s.Rates.takeSend(batch.Caller, count, s.Now()) {
		return codeTooManyMessages
	}
	admitted := make([]Message, 0, count)
	for _, entry := range batch.Messages {
		message, code := s.admit(ctx, batch.Caller, entry)
		if code != "" {
			return code
		}
		admitted = append(admitted, message)
	}
	for _, message := range admitted {
		s.Channels.Publish(message.Key, message.frame(), nil)
	}
	return ""
}

// admit is one message's checks: its topic, event and payload, then that the caller may
// write broadcast there.
func (s Sender) admit(ctx context.Context, caller Caller, entry BatchMessage) (Message, string) {
	if !channelName(entry.Topic) {
		return Message{}, codeTopicInvalid
	}
	key := ChannelKey{Topic: TopicPrefix + entry.Topic, Private: entry.Private}
	message, code := s.Settings.admitMessage(key, entry.Event, entry.Payload)
	if code != "" {
		return Message{}, code
	}
	request := GrantRequest{
		Access: s.Access, Caller: caller, Name: entry.Topic, Private: entry.Private,
		AllowPublic: s.Settings.AllowPublicChannels,
	}
	grant, code := ChannelGrant(ctx, request)
	if code == "" && !writable(grant) {
		code = codeChannelAccessDenied
	}
	return message, code
}
