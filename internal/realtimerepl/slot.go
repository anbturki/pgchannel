package realtimerepl

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// SQLSTATEs the slot commands answer (PostgreSQL 18 Appendix A): a slot that does not
// exist, one that does, one another session is reading, and one in the wrong state, which
// a lost slot answers but a server without logical decoding answers too.
const (
	undefinedObject = "42704"
	duplicateObject = "42710"
	objectInUse     = "55006"
	wrongState      = "55000"
)

// The replication commands (54.4): a logical slot with pgoutput that exports no snapshot,
// streaming from the slot's confirmed point with protocol version 1, the
// publication and the logical decoding messages realtime.send() writes. A walsender
// session takes the simple query protocol alone, so names are checked, never bound.
const (
	tryLockStatement  = "select pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended('%s', 0))"
	createSlotCommand = "CREATE_REPLICATION_SLOT %s LOGICAL pgoutput (SNAPSHOT 'nothing')"
	dropSlotCommand   = "DROP_REPLICATION_SLOT %s"
	startCommand      = "START_REPLICATION SLOT %s LOGICAL %s (proto_version '1', publication_names '%s', messages 'true')"
	lockTaken         = "t"
	// slotLostStatement: Postgres gave up the slot, for one because it held more WAL than
	// max_slot_wal_keep_size, and never sends from it again (52.20 pg_replication_slots).
	slotLostStatement = "select wal_status operator(pg_catalog.=) 'lost' from pg_catalog.pg_replication_slots where slot_name operator(pg_catalog.=) '%s'"
	slotLost          = "t"
)

// safeName is what a slot or publication name may hold here: our own names only.
var safeName = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

var (
	errSlotGone     = errors.New("realtimerepl: the slot does not exist or is lost")
	errNameRefused  = errors.New("realtimerepl: a slot or publication name outside [a-z0-9_]")
	errStartRefused = errors.New("realtimerepl: the server did not start streaming")
)

// slotCommands are one slot's commands on a walsender session.
type slotCommands struct {
	conn *pgconn.PgConn
	name string
}

// lock takes the slot's session advisory lock, held until the connection closes, so one
// reader at a time prepares, reads or drops the slot; ErrChangeSlotHeld when another has it.
func (s slotCommands) lock(ctx context.Context) error {
	if !safeName.MatchString(s.name) {
		return errNameRefused
	}
	results, err := s.conn.Exec(ctx, fmt.Sprintf(tryLockStatement, s.name)).ReadAll()
	if err != nil {
		return fmt.Errorf("realtimerepl: lock the slot: %w", err)
	}
	if !answers(results, lockTaken) {
		return realtime.ErrChangeSlotHeld
	}
	return nil
}

func answers(results []*pgconn.Result, want string) bool {
	return len(results) == 1 && len(results[0].Rows) == 1 && string(results[0].Rows[0][0]) == want
}

func (s slotCommands) isLost(ctx context.Context) (bool, error) {
	results, err := s.conn.Exec(ctx, fmt.Sprintf(slotLostStatement, s.name)).ReadAll()
	if err != nil {
		return false, fmt.Errorf("realtimerepl: read the slot's state: %w", err)
	}
	return answers(results, slotLost), nil
}

// resume streams from the slot after from; errSlotGone when there is no slot to resume.
func (s slotCommands) resume(ctx context.Context, publication string, from uint64) error {
	refusal := s.start(ctx, publication, from)
	switch sqlStateOf(refusal) {
	case undefinedObject:
		return errSlotGone
	case wrongState:
		lost, err := s.isLost(ctx)
		if err != nil {
			return err
		}
		if lost {
			return errSlotGone
		}
	}
	return refusal
}

func (s slotCommands) create(ctx context.Context) error {
	_, err := s.conn.Exec(ctx, fmt.Sprintf(createSlotCommand, s.name)).ReadAll()
	if sqlStateOf(err) == duplicateObject {
		return nil
	}
	return slotError("create the slot", err)
}

func (s slotCommands) drop(ctx context.Context) error {
	_, err := s.conn.Exec(ctx, fmt.Sprintf(dropSlotCommand, s.name)).ReadAll()
	if sqlStateOf(err) == undefinedObject {
		return nil
	}
	return slotError("drop the slot", err)
}

// slotStart asks for the slot's own confirmed point.
const slotStart uint64 = 0

// restart drops whatever slot is left and streams from a new one.
func (s slotCommands) restart(ctx context.Context, publication string) error {
	if err := s.drop(ctx); err != nil {
		return err
	}
	if err := s.create(ctx); err != nil {
		return err
	}
	return s.start(ctx, publication, slotStart)
}

// start sends START_REPLICATION from the slot's confirmed point or from, whichever is
// later, and waits for the server to switch to copy-both mode. A refusal is read through
// to its ReadyForQuery, so the session takes the next command.
func (s slotCommands) start(ctx context.Context, publication string, from uint64) error {
	if !safeName.MatchString(publication) {
		return errNameRefused
	}
	s.conn.Frontend().SendQuery(&pgproto3.Query{String: fmt.Sprintf(startCommand, s.name, lsnText(from), publication)})
	if err := s.conn.Frontend().Flush(); err != nil {
		return fmt.Errorf("realtimerepl: start streaming: %w", err)
	}
	refusal := errStartRefused
	for {
		message, err := s.conn.ReceiveMessage(ctx)
		if err != nil {
			return fmt.Errorf("realtimerepl: start streaming: %w", err)
		}
		switch reply := message.(type) {
		case *pgproto3.CopyBothResponse:
			return nil
		case *pgproto3.ErrorResponse:
			refusal = slotError("start streaming", pgconn.ErrorResponseToPgError(reply))
		case *pgproto3.ReadyForQuery:
			return refusal
		}
	}
}

// lsnText writes an LSN as the replication commands take it, two hex halves (54.4).
func lsnText(lsn uint64) string { return fmt.Sprintf("%X/%X", lsn>>32, uint32(lsn)) }

// slotError names a slot another session reads as held, so the feed waits rather than
// fights; any other failure is wrapped as it came.
func slotError(doing string, err error) error {
	if err == nil {
		return nil
	}
	if sqlStateOf(err) == objectInUse {
		return realtime.ErrChangeSlotHeld
	}
	return fmt.Errorf("realtimerepl: %s: %w", doing, err)
}

func sqlStateOf(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
