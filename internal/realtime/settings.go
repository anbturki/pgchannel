package realtime

import "time"

// Settings are the server's limits and timings; config reads each from the environment.
// A zero rate or cap refuses everything.
type Settings struct {
	AllowPublicChannels bool

	HeartbeatTimeout         time.Duration
	MaxFrameBytes            int64
	MaxConnections           int64
	MaxChannelsPerConnection int64
	SendQueueFrames          int64
	// SendQueueBytes bounds what waits for one slow socket; a frame of any size fits an empty queue.
	SendQueueBytes int64

	// The rates across every socket and HTTP send, then those of one socket or HTTP sender.
	MaxMessagesPerSecond       int64
	MaxJoinsPerSecond          int64
	MaxPresenceEventsPerSecond int64
	MaxSenderMessagesPerSecond int64
	// MaxPrivateJoinsPerSecond bounds the policy checks one socket's joins cause and, counted
	// apart, those its new tokens cause past one for each of MaxChannelsPerConnection.
	MaxPrivateJoinsPerSecond int64

	MaxBroadcastPayloadBytes int64
	BroadcastEventMaxLength  int64
	// MaxBatchMessages bounds one HTTP send; MaxSenders the HTTP senders counted at once.
	MaxBatchMessages   int64
	MaxSenders         int64
	IdempotencyLife    time.Duration
	IdempotencyEntries int64

	MaxPresencePayloadBytes  int64
	MaxPresenceKeysPerObject int64
	// One socket makes at most MaxPresenceCallsPerWindow presence calls each PresenceCallWindow.
	MaxPresenceCallsPerWindow int64
	PresenceCallWindow        time.Duration

	// PolicyCacheLife is how long a policy answer or a table's shape is kept, a policy answer
	// never past the token it was asked for.
	PolicyCacheLife    time.Duration
	PolicyCacheEntries int64

	// MaxChangesPerSecond bounds the row changes delivered; past it they wait in ChangeQueue,
	// and past that they are lost and every subscriber is told.
	MaxChangesPerSecond           int64
	ChangeQueue                   int64
	ChangeRetry                   time.Duration
	MaxChangeSubscriptionsPerJoin int64
	// MaxChangeSubscriptions bounds one socket's across its channels.
	MaxChangeSubscriptions int64
	MaxFilterConditions    int64
	MaxFilterInValues      int64
	MaxChangePayloadBytes  int64
	// MaxChangeChecks bounds the database checks one change runs at once.
	MaxChangeChecks int64
}

// senderRate is the messages one sender may send each second: a secret key's is the
// server's own.
func (s Settings) senderRate(server bool) int64 {
	if server {
		return s.MaxMessagesPerSecond
	}
	return s.MaxSenderMessagesPerSecond
}
