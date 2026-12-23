package realtime

import "time"

// ChangeKind is what a committed change did to its table's rows.
type ChangeKind string

const (
	ChangeInsert   ChangeKind = "INSERT"
	ChangeUpdate   ChangeKind = "UPDATE"
	ChangeDelete   ChangeKind = "DELETE"
	ChangeTruncate ChangeKind = "TRUNCATE"
)

// Relation is a published table as the change stream describes it: its schema, name and
// the columns a row carries, in order.
type Relation struct {
	ID      uint32
	Schema  string
	Table   string
	Columns []Column
}

// Column is one column of a Relation; Key marks a column of the table's replica identity.
type Column struct {
	Name   string
	TypeID uint32
	Key    bool
}

// ValueState says what a Value carries.
type ValueState uint8

const (
	// ValueNull is SQL NULL.
	ValueNull ValueState = iota
	// ValueUnchanged is a TOASTed value the update left as it was; the stream does not send it.
	ValueUnchanged
	// ValueText is a value in its type's text form, in Text.
	ValueText
)

// Value is one column's value of a row, in the column's order.
type Value struct {
	State ValueState
	Text  string
}

// Row is a row's values, one per column of its Relation.
type Row []Value

// Commit is the transaction a change belongs to: where it ends in the log and when it
// committed.
type Commit struct {
	LSN  uint64
	Time time.Time
}

// Change is one committed change of a published table.
// New is the row after an insert or update; Old the row before an update or a delete, nil
// when the table's replica identity sends none, and only its key columns (OldIsKey) unless
// the identity is full. A truncate names its tables in Truncated and carries no rows.
type Change struct {
	Kind      ChangeKind
	Relation  *Relation
	Truncated []*Relation
	New       Row
	Old       Row
	OldIsKey  bool
	Commit    Commit
}

// LogicalMessage is a pg_logical_emit_message record the stream carried: whether it was
// written in its transaction, its prefix and content, which the reader trusts no further
// than the database it came from.
type LogicalMessage struct {
	Transactional bool
	Prefix        string
	Content       []byte
}
