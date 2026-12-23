package realtime

import (
	"encoding/json"
	"slices"
)

// maxIdentifierBytes is the longest schema or table name: PostgreSQL keeps 63 bytes of an
// identifier (NAMEDATALEN - 1, "Identifiers and Key Words").
const maxIdentifierBytes = 63

// changesConfig is the part of a join's config this feature reads.
type changesConfig struct {
	PostgresChanges []wireChangeEntry `json:"postgres_changes"`
}

// wireChangeEntry is one config.postgres_changes entry as a client sends it; Select nil asks for every column.
type wireChangeEntry struct {
	Event  string   `json:"event"`
	Schema string   `json:"schema"`
	Table  *string  `json:"table"`
	Filter *string  `json:"filter"`
	Select []string `json:"select"`
}

// replyEntry is an accepted entry in the join's reply: as sent, plus its id.
type replyEntry struct {
	ID     uint64  `json:"id"`
	Event  string  `json:"event"`
	Schema string  `json:"schema"`
	Table  *string `json:"table,omitempty"`
	Filter *string `json:"filter,omitempty"`
}

// ChangeEntry is one change subscription a join asked for, read and checked.
type ChangeEntry struct {
	ID      uint64
	Event   ChangeEvent
	Table   TableName
	Filters []ChangeFilter
	Select  []string
	reply   replyEntry
}

// entryReader reads a join's entries under the server's bounds.
type entryReader struct {
	filters    filterParser
	maxEntries int64
}

// entriesOf reads config.postgres_changes, or the refusal code: an event outside the
// closed set, a wildcard schema with a named table, a filter or select on a wildcard,
// more entries than one join takes, or a filter the parser refuses.
func (r entryReader) entriesOf(config json.RawMessage) ([]ChangeEntry, string) {
	var wire changesConfig
	if len(config) > 0 && json.Unmarshal(config, &wire) != nil {
		return nil, codeFilterInvalid
	}
	if int64(len(wire.PostgresChanges)) > r.maxEntries {
		return nil, codeFilterInvalid
	}
	entries := make([]ChangeEntry, 0, len(wire.PostgresChanges))
	for _, sent := range wire.PostgresChanges {
		entry, code := r.entryOf(sent)
		if code != "" {
			return nil, code
		}
		entries = append(entries, entry)
	}
	return entries, ""
}

func (r entryReader) entryOf(sent wireChangeEntry) (ChangeEntry, string) {
	table := wildcard
	if sent.Table != nil {
		table = *sent.Table
	}
	entry := ChangeEntry{Event: ChangeEvent(sent.Event), Table: TableName{Schema: sent.Schema, Table: table}, Select: sent.Select}
	if !r.wellFormed(entry, sent) {
		return ChangeEntry{}, codeFilterInvalid
	}
	if sent.Filter != nil {
		filters, err := r.filters.parse(*sent.Filter)
		if err != nil {
			return ChangeEntry{}, codeFilterInvalid
		}
		entry.Filters = filters
	}
	entry.reply = replyEntry{Event: sent.Event, Schema: sent.Schema, Table: sent.Table, Filter: sent.Filter}
	return entry, ""
}

func (r entryReader) wellFormed(entry ChangeEntry, sent wireChangeEntry) bool {
	isNamed := validIdentifier(entry.Table.Schema) && validIdentifier(entry.Table.Table)
	isWildcardSchema := entry.Table.Schema == wildcard
	isWildcardTable := entry.Table.Table == wildcard
	hasFilter := sent.Filter != nil && *sent.Filter != ""
	asksColumns := hasFilter || sent.Select != nil
	return knownChangeEvent(entry.Event) && isNamed && (!isWildcardSchema || isWildcardTable) &&
		(!isWildcardTable || !asksColumns)
}

func validIdentifier(name string) bool { return name != "" && len(name) <= maxIdentifierBytes }

// named: the entry names one table, no wildcard.
func (e ChangeEntry) named() bool {
	return e.Table.Schema != wildcard && e.Table.Table != wildcard
}

// matches: the entry listens for change's table and kind.
func (e ChangeEntry) matches(change Change) bool {
	relation := change.Relation
	isTable := (e.Table.Schema == wildcard || e.Table.Schema == relation.Schema) &&
		(e.Table.Table == wildcard || e.Table.Table == relation.Table)
	return isTable && (e.Event == ChangeEventAll || e.Event == ChangeEvent(change.Kind))
}

// filtersGuardedDeletes: the entry hears deletes of a table row level security guards and
// filters on a column outside its key. No policy judges a delete's old row, so such a
// filter would tell an end user which rows it may not read hold a value.
func (e ChangeEntry) filtersGuardedDeletes(shape TableShape) bool {
	hearsDeletes := e.Event == ChangeEventAll || e.Event == ChangeEventDelete
	if !hearsDeletes || !shape.RowSecurity {
		return false
	}
	for _, filter := range e.Filters {
		if column, _ := shape.columnOf(filter.Column); !column.Key {
			return true
		}
	}
	return false
}

// columnsReadable: every column a filter or select names is one the role may read.
func (e ChangeEntry) columnsReadable(shape TableShape) bool {
	named := slices.Clone(e.Select)
	for _, filter := range e.Filters {
		named = append(named, filter.Column)
	}
	for _, name := range named {
		column, found := shape.columnOf(name)
		if !found || !column.Readable {
			return false
		}
	}
	return true
}
