package realtime

import (
	"encoding/json"

	"github.com/anbturki/pgchannel/internal/problem"
)

// Frame is one protocol message, a JSON object. Seq numbers every frame the server sends on
// a topic, so a client sees a gap.
type Frame struct {
	Topic   string          `json:"topic"`
	Event   Event           `json:"event"`
	Payload json.RawMessage `json:"payload"`
	Ref     *string         `json:"ref"`
	JoinRef *string         `json:"join_ref"`
	Seq     uint64          `json:"seq,omitempty"`
}

// replyPayload is a phx_reply's payload: the outcome and what it answers.
type replyPayload struct {
	Status   ReplyStatus `json:"status"`
	Response any         `json:"response"`
}

// The refusal codes this package answers with, each in package problem.
const (
	codeTopicInvalid        = "realtime_topic_invalid"
	codeChannelNotJoined    = "realtime_channel_not_joined"
	codeEventInvalid        = "realtime_event_invalid"
	codeTooManyChannels     = "realtime_too_many_channels"
	codePublicNotAllowed    = "realtime_public_channels_not_allowed"
	codeChannelAccessDenied = "realtime_channel_access_denied"
	codeTokenExpired        = "realtime_token_expired"
	codeUserTokenInvalid    = "user_token_invalid"
	codeUnavailable         = "unavailable"
	codeTooManyMessages     = "realtime_too_many_messages"
	codeTooManyJoins        = "realtime_too_many_joins"
	codePayloadTooLarge     = "realtime_payload_too_large"
	codeEventNameInvalid    = "realtime_broadcast_event_invalid"
	codeBatchTooLarge       = "realtime_broadcast_batch_too_large"
	codeBadRequest          = "bad_request"
	codeFilterInvalid       = "realtime_filter_invalid"
	codeTableNotPublished   = "realtime_table_not_published"
	codeTooManyChanges      = "realtime_too_many_change_subscriptions"
	codeChangesMissed       = "realtime_changes_missed"
	codeChangesUnavailable  = "realtime_changes_unavailable"
)

var emptyPayload = json.RawMessage(`{}`)

// replyTo answers in, on its topic and refs.
func replyTo(in Frame, status ReplyStatus, response any) Frame {
	payload, _ := json.Marshal(replyPayload{Status: status, Response: response})
	return Frame{Topic: in.Topic, Event: EventReply, Payload: payload, Ref: in.Ref, JoinRef: in.JoinRef}
}

// refuse answers in with code's problem document (RFC 9457), the public wording only.
func refuse(in Frame, code string) Frame {
	return replyTo(in, ReplyError, problem.DocumentOf(code))
}

func closeOf(topic string, joinRef *string) Frame {
	return Frame{Topic: topic, Event: EventClose, Payload: emptyPayload, JoinRef: joinRef}
}

// closeRefused closes a joined channel the server no longer admits, its refusal (RFC
// 9457) as the payload.
func closeRefused(topic string, joinRef *string, code string) Frame {
	payload, _ := json.Marshal(problem.DocumentOf(code))
	return Frame{Topic: topic, Event: EventClose, Payload: payload, JoinRef: joinRef}
}
