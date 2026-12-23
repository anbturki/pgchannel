// Package realtime holds the protocol and the rules of a socket: frames in, frames out,
// with no network, WebSocket or database library.
package realtime

import (
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// The wire. PROTOCOL.md describes it; the TypeScript client holds the same values.
const (
	WebsocketPath    = "/realtime/v1/websocket"
	BroadcastPath    = "/realtime/v1/broadcast"
	VersionParameter = "vsn"
	ProtocolVersion  = "1.0.0"
	TopicPrefix      = "realtime:"
	ConnectionTopic  = "phoenix"
	// Subprotocol is the one WebSocket subprotocol the server selects. A browser offers its
	// API key beside it, as APIKeySubprotocolPrefix followed by the key.
	Subprotocol             = "pgchannel.v1"
	APIKeySubprotocolPrefix = "apikey."

	refMaxLength        = 64
	wildcard            = "*"
	negationPrefix      = "not."
	smallFieldMaxBytes  = 64
	subscribedMessage   = "Subscribed to database changes"
	presenceKeyMaxRunes = 255
)

// Publication is the Postgres publication whose tables' changes are served, and SlotPrefix
// starts the replication slot's name.
const (
	Publication = "pgchannel"
	SlotPrefix  = "pgchannel_"
	// SendMessagePrefix marks the logical decoding messages realtime.send() writes.
	SendMessagePrefix = "pgchannel.v1"
)

// TopicNamePattern is what a channel's name may hold; realtime.send() checks it too.
const TopicNamePattern = `^[A-Za-z0-9_=@,.;:-]{1,164}$`

var (
	topicName       = regexp.MustCompile(TopicNamePattern)
	noControlSymbol = regexp.MustCompile(`^[^\x00-\x1F\x7F]+$`)
)

// Event is a frame's event.
type Event string

const (
	EventJoin            Event = "phx_join"
	EventLeave           Event = "phx_leave"
	EventHeartbeat       Event = "heartbeat"
	EventAccessToken     Event = "access_token"
	EventReply           Event = "phx_reply"
	EventClose           Event = "phx_close"
	EventBroadcast       Event = "broadcast"
	EventPresence        Event = "presence"
	EventPresenceState   Event = "presence_state"
	EventPresenceDiff    Event = "presence_diff"
	EventPostgresChanges Event = "postgres_changes"
	EventSystem          Event = "system"
)

// ReplyStatus is a reply's outcome.
type ReplyStatus string

const (
	ReplyOK    ReplyStatus = "ok"
	ReplyError ReplyStatus = "error"
)

// SystemStatus is a system frame's status.
type SystemStatus string

const (
	SystemOK    SystemStatus = "ok"
	SystemError SystemStatus = "error"
)

// CloseReason is why the server closed a socket, sent as the close frame's reason.
type CloseReason string

const (
	CloseDraining          CloseReason = "draining"
	CloseHeartbeatTimeout  CloseReason = "heartbeat_timeout"
	CloseFrameInvalid      CloseReason = "frame_invalid"
	CloseTokenExpired      CloseReason = "token_expired"
	CloseBinaryUnsupported CloseReason = "binary_unsupported"
	CloseSendQueueFull     CloseReason = "send_queue_full"
)

// closeCodes are RFC 6455 section 7.4.1 and the IANA WebSocket Close Code registry's.
var closeCodes = map[CloseReason]int{
	CloseDraining:          1012,
	CloseHeartbeatTimeout:  1008,
	CloseFrameInvalid:      1007,
	CloseTokenExpired:      1008,
	CloseBinaryUnsupported: 1003,
	CloseSendQueueFull:     1013,
}

// Code is the WebSocket close code of the reason.
func (r CloseReason) Code() int { return closeCodes[r] }

// PresenceOperation is what a presence event asks.
type PresenceOperation string

const (
	PresenceTrack   PresenceOperation = "track"
	PresenceUntrack PresenceOperation = "untrack"
)

var presenceOperations = []PresenceOperation{PresenceTrack, PresenceUntrack}

// ChangeEvent is what a change subscription listens for: one row change, or every one.
type ChangeEvent string

const (
	ChangeEventAll    ChangeEvent = "*"
	ChangeEventInsert ChangeEvent = ChangeEvent(ChangeInsert)
	ChangeEventUpdate ChangeEvent = ChangeEvent(ChangeUpdate)
	ChangeEventDelete ChangeEvent = ChangeEvent(ChangeDelete)
)

var changeEvents = []ChangeEvent{ChangeEventAll, ChangeEventInsert, ChangeEventUpdate, ChangeEventDelete}

// FilterOperator is a row filter's comparison.
type FilterOperator string

const (
	FilterEq         FilterOperator = "eq"
	FilterNeq        FilterOperator = "neq"
	FilterLt         FilterOperator = "lt"
	FilterLte        FilterOperator = "lte"
	FilterGt         FilterOperator = "gt"
	FilterGte        FilterOperator = "gte"
	FilterIn         FilterOperator = "in"
	FilterLike       FilterOperator = "like"
	FilterIlike      FilterOperator = "ilike"
	FilterMatch      FilterOperator = "match"
	FilterImatch     FilterOperator = "imatch"
	FilterIs         FilterOperator = "is"
	FilterIsDistinct FilterOperator = "isdistinct"
)

var filterOperators = []FilterOperator{
	FilterEq, FilterNeq, FilterLt, FilterLte, FilterGt, FilterGte, FilterIn,
	FilterLike, FilterIlike, FilterMatch, FilterImatch, FilterIs, FilterIsDistinct,
}

// IsValues are the values an is filter takes, each its own SQL keyword.
var IsValues = []string{"null", "true", "false", "unknown"}

func channelName(name string) bool { return topicName.MatchString(name) }

// nameOf is a channel topic's name, what realtime.topic() answers a policy.
func nameOf(topic string) string { return strings.TrimPrefix(topic, TopicPrefix) }

func broadcastEventName(event string, maxLength int64) bool {
	return noControlSymbol.MatchString(event) && int64(utf8.RuneCountInString(event)) <= maxLength
}

func presenceKey(key string) bool {
	return noControlSymbol.MatchString(key) && utf8.RuneCountInString(key) <= presenceKeyMaxRunes
}

func knownChangeEvent(event ChangeEvent) bool { return slices.Contains(changeEvents, event) }

func knownFilterOperator(operator FilterOperator) bool {
	return slices.Contains(filterOperators, operator)
}
