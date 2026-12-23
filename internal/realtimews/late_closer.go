package realtimews

import (
	"sync"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// lateCloser is what the hub holds for a socket admitted before its session exists: a
// drain that reaches it in between closes the session the moment it is attached.
type lateCloser struct {
	mu      sync.Mutex
	session *realtime.Session
	reason  *realtime.CloseReason
}

func (l *lateCloser) Close(reason realtime.CloseReason) {
	l.mu.Lock()
	session := l.session
	if session == nil && l.reason == nil {
		l.reason = &reason
	}
	l.mu.Unlock()
	if session != nil {
		session.Close(reason)
	}
}

func (l *lateCloser) attach(session *realtime.Session) {
	l.mu.Lock()
	l.session = session
	reason := l.reason
	l.mu.Unlock()
	if reason != nil {
		session.Close(*reason)
	}
}
