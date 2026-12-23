package realtimews

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/pgchannel/internal/problem"
	"github.com/anbturki/pgchannel/internal/realtime"
)

// socket is one accepted connection: a reader that hands each message to its session, and
// one writer, the only goroutine that writes to the connection, which drains the session's
// queue and closes the connection when the session asks.
type socket struct {
	ws      *websocket.Conn
	config  Config
	session *realtime.Session
	log     *slog.Logger
}

// serveSocket holds the socket against the hub's caps, upgrades it and serves it until it
// closes. admit checked the origin, so coder/websocket's own same-host check is skipped;
// the subprotocol selected is the protocol's, never the one that carries a key.
func (c Config) serveSocket(w http.ResponseWriter, r *http.Request, isServer bool, log *slog.Logger) {
	closer := &lateCloser{}
	release, err := c.Hub.Admit(closer, isServer)
	if err != nil {
		problem.Write(w, admitRefusalOf(err))
		return
	}
	defer release()
	session := realtime.NewSession(c.sessionDeps(isServer, log))
	defer session.End()
	closer.attach(session)
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Time{})
	_ = controller.SetWriteDeadline(time.Time{})
	options := &websocket.AcceptOptions{InsecureSkipVerify: true, Subprotocols: []string{realtime.Subprotocol}}
	ws, err := websocket.Accept(w, r, options)
	if err != nil {
		log.Info("upgrade failed")
		return
	}
	ws.SetReadLimit(c.Settings.MaxFrameBytes)
	conn := socket{ws: ws, config: c, session: session, log: log}
	conn.serve()
}

func (c Config) sessionDeps(isServer bool, log *slog.Logger) realtime.SessionDeps {
	return realtime.SessionDeps{
		Server:   isServer,
		Channels: c.Hub.Channels(),
		Access:   loggedAccess{next: c.Access, log: log},
		Tokens:   c.UserTokens,
		Settings: c.Settings,
		Features: []realtime.JoinFeature{c.Changes, realtime.Presence},
		Rates:    c.Rates,
		Now:      c.Now,
	}
}

func admitRefusalOf(err error) string {
	if errors.Is(err, realtime.ErrTooManyConnections) {
		return codeTooManyConnections
	}
	return codeUnavailable
}

// serve runs the reader beside the writer on a context of the socket's own, not the
// request's, and returns once both are done.
func (s socket) serve() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer func() { _ = s.ws.CloseNow() }()
	go s.cancelLate(ctx, cancel)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		s.readLoop(ctx)
	}()
	s.writeLoop(ctx, readDone)
	cancel()
	_ = s.ws.CloseNow()
	<-readDone
}

// closeGrace is how long a closing socket may still take the frame being written.
const closeGrace = 5 * time.Second

// cancelLate ends a closing socket whose peer takes no data, so it cannot hold up a drain.
func (s socket) cancelLate(ctx context.Context, cancel context.CancelFunc) {
	select {
	case <-ctx.Done():
		return
	case <-s.session.Closing():
	}
	select {
	case <-ctx.Done():
	case <-time.After(closeGrace):
		cancel()
	}
}

// readLoop answers each message until the socket closes. The heartbeat timer restarts on
// every message received, as a Phoenix socket's timeout counts from the last data in.
func (s socket) readLoop(ctx context.Context) {
	quiet := time.AfterFunc(s.config.Settings.HeartbeatTimeout, func() { s.session.Close(realtime.CloseHeartbeatTimeout) })
	defer quiet.Stop()
	for {
		kind, message, err := s.ws.Read(ctx)
		if err != nil {
			return
		}
		quiet.Reset(s.config.Settings.HeartbeatTimeout)
		if kind != websocket.MessageText {
			s.session.Close(realtime.CloseBinaryUnsupported)
			return
		}
		if errors.Is(s.session.Receive(ctx, message), realtime.ErrFrameInvalid) {
			s.session.Close(realtime.CloseFrameInvalid)
			return
		}
	}
}

// writeLoop writes the session's frames in order until it asks to close, a write fails,
// or the reader is done; a peer that takes no frame for a heartbeat timeout is gone.
func (s socket) writeLoop(ctx context.Context, readDone <-chan struct{}) {
	for {
		select {
		case frame := <-s.session.Outbound():
			err := s.write(ctx, frame)
			s.session.Written(frame)
			if err != nil {
				return
			}
		case <-s.session.Closing():
			s.close(s.session.CloseReason())
			return
		case <-readDone:
			s.closeIfAsked()
			return
		}
	}
}

func (s socket) write(ctx context.Context, frame realtime.Frame) error {
	writeCtx, cancel := context.WithTimeout(ctx, s.config.Settings.HeartbeatTimeout)
	defer cancel()
	return wsjson.Write(writeCtx, s.ws, frame)
}

// closeIfAsked closes with the session's reason when the reader stopped because of it.
func (s socket) closeIfAsked() {
	select {
	case <-s.session.Closing():
		s.close(s.session.CloseReason())
	default:
	}
}

func (s socket) close(reason realtime.CloseReason) {
	s.log.Info("socket closed by the server", "reason", reason)
	_ = s.ws.Close(websocket.StatusCode(reason.Code()), string(reason))
}
