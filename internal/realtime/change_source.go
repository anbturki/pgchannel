package realtime

import (
	"context"
	"errors"
)

// ErrChangeSlotHeld: another reader holds the slot; this one waits and tries again, so two
// never read one database at once.
var ErrChangeSlotHeld = errors.New("realtime: the change slot is held by another reader")

// ChangeSink takes what a change stream reads, in commit order. A call never blocks on a
// subscriber; once a transaction's calls return, the source may confirm it to the server.
type ChangeSink interface {
	// Reading: the stream holds the slot and reads from it.
	Reading()
	// Through: every change the slot holds up to lsn has been handed on; a later read of
	// the same slot resumes after it, so a reconnect sends nothing twice.
	Through(lsn uint64)
	Change(change Change)
	Message(message LogicalMessage)
	// SlotGone: the slot was dropped or lost, with the changes it held. Nothing reaches a
	// subscriber until Reading, which comes once a new slot is read.
	SlotGone()
}

// ChangeStream is one read of the database's changes: Fresh for a feed's first read, which
// starts from a new slot (a slot left by a reader that died holds changes from before any
// subscriber came); a later read resumes the slot after From, the last Through, and
// makes it again when gone.
type ChangeStream struct {
	Fresh bool
	From  uint64
}

// ChangeSource reads the database's committed changes through a logical replication slot.
type ChangeSource interface {
	// Stream reads until ctx ends or the stream fails; ErrChangeSlotHeld when another
	// reader holds the slot.
	Stream(ctx context.Context, stream ChangeStream, sink ChangeSink) error
	// Drop removes the slot; a slot already gone is no error.
	Drop(ctx context.Context) error
}
