package realtime

import (
	"context"
	"encoding/json"
)

// TableName is a table, by schema and name.
type TableName struct {
	Schema string
	Table  string
}

// ShapeRequest asks how a table looks to a role: Role is anon or authenticated, or ""
// for a secret key, which reads every column.
type ShapeRequest struct {
	Table TableName
	Role  string
}

// ShapeColumn is one column of a table: its type as SQL names it (for casts), its type's
// name (what an event's columns list), whether it is part of the primary key and whether
// the role may read it.
type ShapeColumn struct {
	Name     string
	Type     string
	TypeName string
	Key      bool
	Readable bool
}

// TableShape is a table as the change subscriptions judge it: whether it exists as a
// table, whether the publication holds it, whether row level
// security guards it, and its columns in order.
type TableShape struct {
	Found       bool
	Published   bool
	RowSecurity bool
	Columns     []ShapeColumn
}

// RowValues are a row's values by column name; a column absent from it is unknown (a
// TOASTed value the change did not carry).
type RowValues map[string]Value

// ChangeCheck judges one change for the subscriptions of one caller: renders New and Old
// (nil when absent) as JSON under the table's types, evaluates each subscription's filters
// on Filtered (New, or Old for a delete), and, with CheckRow, whether the caller's role
// and claims may read the row New names by its primary key as it stands now, still holding
// New's values in every column the role reads. Role ""
// runs as the server's own login, under no role.
type ChangeCheck struct {
	Table    TableName
	Shape    TableShape
	Role     string
	Claims   json.RawMessage
	New      RowValues
	Old      RowValues
	Filtered RowValues
	Filters  [][]ChangeFilter
	CheckRow bool
	// Current evaluates the filters on the row New names as the role reads it now, and
	// renders nothing; the row is not readable when the role reads none.
	Current bool
}

// ChangeVerdict is a check's answer: each column's JSON value of New and Old, whether
// each subscription's filters matched, and whether the row is readable (true when not
// asked).
type ChangeVerdict struct {
	Record    map[string]json.RawMessage
	OldRecord map[string]json.RawMessage
	Matches   []bool
	Readable  bool
	// Overtaken: the role reads the row as it is now, but it no longer holds New's values.
	Overtaken bool
}

// ChangeAccess reads the database for the change subscriptions. A failure comes as a
// *AccessFailure.
type ChangeAccess interface {
	Shape(ctx context.Context, request ShapeRequest) (TableShape, error)
	Check(ctx context.Context, check ChangeCheck) (ChangeVerdict, error)
}

// columnOf is the shape's column called name.
func (s TableShape) columnOf(name string) (ShapeColumn, bool) {
	for _, column := range s.Columns {
		if column.Name == name {
			return column, true
		}
	}
	return ShapeColumn{}, false
}

// keyReadable: the table has a primary key the role may read in full, so its rows can be
// named to it.
func (s TableShape) keyReadable() bool {
	hasKey := false
	for _, column := range s.Columns {
		if column.Key && !column.Readable {
			return false
		}
		hasKey = hasKey || column.Key
	}
	return hasKey
}
