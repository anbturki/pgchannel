package realtimerepl

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// The copy-both messages of 54.4: the server's WAL data and keepalive, the client's
// standby status update.
const (
	walData        = 'w'
	keepalive      = 'k'
	statusUpdate   = 'r'
	walHeaderBytes = 24
	statusBytes    = 34
	replyNow       = 1
)

var errStreamEnded = errors.New("realtimerepl: the server ended the stream")

// streamReader reads one copy-both stream: every change goes to the sink as it arrives,
// and only once a transaction's last call returned is its end confirmed to the server, at
// most every StatusInterval or when the server asks. The sink never waits on a subscriber,
// so a change confirmed has been queued for every subscriber, though a subscriber may
// still be dropped before it reads it: at most once.
type streamReader struct {
	conn       *pgconn.PgConn
	settings   Settings
	sink       realtime.ChangeSink
	decoder    *decoder
	confirmed  uint64
	nextStatus time.Time
}

func newStreamReader(conn *pgconn.PgConn, settings Settings, sink realtime.ChangeSink) *streamReader {
	return &streamReader{
		conn: conn, settings: settings, sink: sink, decoder: newDecoder(settings.MaxRelations),
		nextStatus: settings.Now().Add(settings.StatusInterval),
	}
}

func (r *streamReader) read(ctx context.Context) error {
	for {
		if !r.settings.Now().Before(r.nextStatus) {
			if err := r.sendStatus(); err != nil {
				return err
			}
		}
		message, err := r.receive(ctx)
		if err != nil {
			return err
		}
		if message == nil {
			continue
		}
		if err := r.handle(message); err != nil {
			return err
		}
	}
}

// receive waits for the next message until the next status update is due: nil then.
func (r *streamReader) receive(ctx context.Context) (pgproto3.BackendMessage, error) {
	waitCtx, cancel := context.WithDeadline(ctx, r.nextStatus)
	defer cancel()
	message, err := r.conn.ReceiveMessage(waitCtx)
	if err == nil {
		return message, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if pgconn.Timeout(err) {
		return nil, nil
	}
	return nil, fmt.Errorf("realtimerepl: read the stream: %w", err)
}

func (r *streamReader) handle(message pgproto3.BackendMessage) error {
	switch in := message.(type) {
	case *pgproto3.CopyData:
		return r.copyData(in.Data)
	case *pgproto3.ErrorResponse:
		return fmt.Errorf("realtimerepl: the stream failed: %w", pgconn.ErrorResponseToPgError(in))
	case *pgproto3.NoticeResponse, *pgproto3.ParameterStatus:
		return nil
	}
	return errStreamEnded
}

func (r *streamReader) copyData(data []byte) error {
	if len(data) == 0 {
		return errMessageShort
	}
	switch data[0] {
	case walData:
		if len(data) < 1+walHeaderBytes {
			return errMessageShort
		}
		return r.walData(data[1+walHeaderBytes:])
	case keepalive:
		return r.keepalive(data[1:])
	}
	return fmt.Errorf("%w: copy data %q", errUnexpectedMessage, data[0])
}

func (r *streamReader) walData(message []byte) error {
	result, err := r.decoder.decode(message)
	if err != nil {
		return err
	}
	switch {
	case result.change != nil:
		r.sink.Change(*result.change)
	case result.message != nil:
		r.sink.Message(*result.message)
	case result.commitEnd != 0:
		r.handedOn(result.commitEnd)
	}
	return nil
}

// handedOn moves the position the reader confirms, and the feed resumes from.
func (r *streamReader) handedOn(lsn uint64) {
	if lsn <= r.confirmed {
		return
	}
	r.confirmed = lsn
	r.sink.Through(lsn)
}

// keepalive: outside a transaction everything up to the server's end of WAL that this
// slot sends has been handed on, so the reader may confirm it, which lets the server free
// WAL no published table wrote.
func (r *streamReader) keepalive(body []byte) error {
	in := &reader{data: body}
	walEnd := in.uint64()
	in.uint64()
	reply := in.byte()
	if in.err != nil {
		return in.err
	}
	if !r.decoder.inside {
		r.handedOn(walEnd)
	}
	if reply == replyNow {
		return r.sendStatus()
	}
	return nil
}

// sendStatus confirms the reader's position as written, flushed and applied (54.4,
// Standby status update).
func (r *streamReader) sendStatus() error {
	now := r.settings.Now()
	status := make([]byte, statusBytes)
	status[0] = statusUpdate
	binary.BigEndian.PutUint64(status[1:], r.confirmed)
	binary.BigEndian.PutUint64(status[9:], r.confirmed)
	binary.BigEndian.PutUint64(status[17:], r.confirmed)
	binary.BigEndian.PutUint64(status[25:], uint64(microsOf(now)))
	r.conn.Frontend().Send(&pgproto3.CopyData{Data: status})
	if err := r.conn.Frontend().Flush(); err != nil {
		return fmt.Errorf("realtimerepl: confirm the stream: %w", err)
	}
	r.nextStatus = now.Add(r.settings.StatusInterval)
	return nil
}
