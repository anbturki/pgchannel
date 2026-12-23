package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrFrameInvalid is a message that is not a protocol v1 frame; the socket closes
// with CloseFrameInvalid.
var ErrFrameInvalid = errors.New("realtime: not a protocol frame")

// channel is one joined topic: the join it answers, the frames sent on it, what the caller
// may do there, and its join config: private, and the broadcast options self and ack.
type channel struct {
	joinRef *string
	sent    uint64
	grant   Grant
	private bool
	self    bool
	ack     bool
}

// SessionDeps are what one socket's session serves with. Server is true for a secret key,
// which no channel policy binds.
type SessionDeps struct {
	Server bool
	// Channels is the hub's registry, which joins enter and broadcasts read.
	Channels *Channels
	Access   ChannelAccess
	Tokens   UserTokens
	Settings Settings
	// Features judge a join's config and answer its reply's keys (postgres_changes, presence).
	Features []JoinFeature
	// Rates count joins, presence calls and messages across every socket.
	Rates *Rates
	Now   func() time.Time
}

// Session is one socket's state: its joined channels, the sequence of every topic, its end
// user, and the one outbound queue its writer drains. Receive belongs to the read loop;
// Close is safe from any goroutine.
type Session struct {
	deps       SessionDeps
	mu         sync.Mutex
	channels   map[string]*channel
	connection uint64
	user       *User
	expiry     *time.Timer
	sends      rateBucket
	joins      rateBucket
	// regrants counts channels judged again under a new token: every channel the socket may
	// hold at once, then as many a second as it may join.
	regrants rateBucket
	// presenceCalls is the socket's presence call window across its channels.
	presenceCalls callWindow
	out           chan Frame
	// queued is the payload bytes in out and in the writer's hands.
	queued    atomic.Int64
	closing   chan struct{}
	closeOnce sync.Once
	reason    CloseReason
}

func NewSession(deps SessionDeps) *Session {
	return &Session{
		deps:     deps,
		channels: map[string]*channel{},
		sends:    newRateBucket(deps.Settings.senderRate(deps.Server), deps.Now()),
		joins:    newRateBucket(deps.Settings.MaxPrivateJoinsPerSecond, deps.Now()),
		regrants: newBurstBucket(deps.Settings.MaxPrivateJoinsPerSecond, deps.Settings.MaxChannelsPerConnection, deps.Now()),
		out:      make(chan Frame, deps.Settings.SendQueueFrames),
		closing:  make(chan struct{}),
	}
}

// Outbound is the frames to write, in order, each with its seq.
func (s *Session) Outbound() <-chan Frame { return s.out }

// Written tells the session its writer is done with frame, so its bytes no longer count.
func (s *Session) Written(frame Frame) { s.queued.Add(-int64(len(frame.Payload))) }

// Closing is closed once the session asks its socket to close; CloseReason says why.
func (s *Session) Closing() <-chan struct{} { return s.closing }

// CloseReason is why the session closed; read it only after Closing.
func (s *Session) CloseReason() CloseReason { return s.reason }

// Close asks the writer to close the socket with reason; the first reason wins.
func (s *Session) Close(reason CloseReason) {
	s.closeOnce.Do(func() {
		s.reason = reason
		close(s.closing)
	})
}

// End leaves every channel; the session takes no frame after it.
func (s *Session) End() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for topic, joined := range s.channels {
		s.removeChannel(topic, joined)
	}
	if s.expiry != nil {
		s.expiry.Stop()
	}
}

// Receive answers one message, its answers queued for the writer, or ErrFrameInvalid.
func (s *Session) Receive(ctx context.Context, message []byte) error {
	in, err := s.decode(message)
	if err != nil {
		return err
	}
	s.answer(ctx, in)
	return nil
}

// deliver queues a broadcast on key's topic while the socket is still joined to that very
// channel (not since rejoined with the other privacy) and its grant, as of the join or the
// last regrant, lets it read broadcast; as the channel's own frame.
func (s *Session) deliver(key ChannelKey, frame Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	joined := s.channels[key.Topic]
	isReceiver := joined != nil && joined.private == key.Private && receivesBroadcast(joined.grant)
	if !isReceiver {
		return
	}
	frame.Topic = key.Topic
	frame.JoinRef = joined.joinRef
	s.enqueue(frame)
}

// removeChannel forgets a joined channel; the caller holds mu.
func (s *Session) removeChannel(topic string, joined *channel) {
	delete(s.channels, topic)
	s.featuresLeft(topic)
	s.deps.Channels.unsubscribe(keyOf(topic, joined), s)
}

func keyOf(topic string, joined *channel) ChannelKey {
	return ChannelKey{Topic: topic, Private: joined.private}
}

func (s *Session) decode(message []byte) (Frame, error) {
	var in Frame
	if err := json.Unmarshal(message, &in); err != nil {
		return Frame{}, ErrFrameInvalid
	}
	isFrame := in.Topic != "" && in.Event != "" && refFits(in.Ref) && refFits(in.JoinRef)
	if !isFrame {
		return Frame{}, ErrFrameInvalid
	}
	return in, nil
}

func refFits(ref *string) bool {
	return ref == nil || len(*ref) <= refMaxLength
}

// send queues frames in order, each numbered.
func (s *Session) send(frames ...Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, frame := range frames {
		if !s.enqueue(frame) {
			return
		}
	}
}

// enqueue numbers and queues one frame; the caller holds mu. A client that does not read
// its frames fills the queue and is closed, so no producer ever waits on it.
func (s *Session) enqueue(frame Frame) bool {
	size := int64(len(frame.Payload))
	queued := s.queued.Add(size)
	if queued > size && queued > s.deps.Settings.SendQueueBytes {
		s.Close(CloseSendQueueFull)
		return false
	}
	select {
	case s.out <- s.stampOne(frame):
		return true
	default:
		s.Close(CloseSendQueueFull)
		return false
	}
}

// stampOne numbers a frame on its joined topic's sequence, or on the connection's for
// any other topic, so a client counts every frame without the server keeping state for
// topics it never joined. The caller holds mu.
func (s *Session) stampOne(frame Frame) Frame {
	counter := &s.connection
	if joined := s.channels[frame.Topic]; joined != nil {
		counter = &joined.sent
	}
	*counter++
	frame.Seq = *counter
	return frame
}

func (s *Session) joined(topic string) *channel {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.channels[topic]
}
