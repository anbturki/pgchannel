package realtime

import (
	"context"
	"encoding/json"
)

// JoinedChannel is a channel a JoinFeature's Joined hook is told of: the socket's session,
// the channel, the join's ref, its config, what the caller may do there and the state the
// feature's Admit accepted.
type JoinedChannel struct {
	Session  *Session
	Key      ChannelKey
	JoinRef  *string
	Config   json.RawMessage
	Grant    Grant
	Accepted any
}

// featureRefusal is the first refusal a feature gives the join's config, "" when none does.
func (s *Session) featureRefusal(config json.RawMessage) string {
	for _, feature := range s.deps.Features {
		if feature.Refusal == nil {
			continue
		}
		if code := feature.Refusal(config); code != "" {
			return code
		}
	}
	return ""
}

// featuresAdmit runs each feature's Admit, keyed by the feature's Key; the first refusal
// refuses the join.
func (s *Session) featuresAdmit(ctx context.Context, topic string, config json.RawMessage) (map[string]FeatureAdmission, string) {
	admitted := map[string]FeatureAdmission{}
	join := FeatureJoin{Session: s, Topic: topic, Caller: s.caller(), Config: config}
	for _, feature := range s.deps.Features {
		if feature.Admit == nil {
			continue
		}
		admission, code := feature.Admit(ctx, join)
		if code != "" {
			return nil, code
		}
		admitted[feature.Key] = admission
	}
	return admitted, ""
}

// featuresJoined runs each feature's Joined hook; the caller holds mu.
func (s *Session) featuresJoined(topic string, joined *channel, config json.RawMessage, admitted map[string]FeatureAdmission) {
	for _, feature := range s.deps.Features {
		if feature.Joined == nil {
			continue
		}
		feature.Joined(JoinedChannel{
			Session: s, Key: keyOf(topic, joined), JoinRef: joined.joinRef, Config: config, Grant: joined.grant,
			Accepted: admitted[feature.Key].State,
		})
	}
}

// featuresLeft runs each feature's Left hook; the caller holds mu.
func (s *Session) featuresLeft(topic string) {
	for _, feature := range s.deps.Features {
		if feature.Left != nil {
			feature.Left(s, topic)
		}
	}
}

// deliverOn queues frame on topic while the socket is still joined there by the join that
// joinRef answered, not since rejoined.
func (s *Session) deliverOn(topic string, joinRef *string, frame Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[topic]
	if joined == nil || joined.joinRef != joinRef {
		return
	}
	frame.Topic = topic
	frame.JoinRef = joinRef
	s.enqueue(frame)
}
