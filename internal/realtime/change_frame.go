package realtime

import (
	"encoding/json"
	"slices"
	"strings"
)

// commitTimestampLayout is commit_timestamp's, UTC to the millisecond.
const commitTimestampLayout = "2006-01-02T15:04:05.000Z"

// changePayload is a postgres_changes frame's payload.
type changePayload struct {
	IDs  []uint64   `json:"ids"`
	Data changeData `json:"data"`
}

type changeData struct {
	Schema          string                     `json:"schema"`
	Table           string                     `json:"table"`
	CommitTimestamp string                     `json:"commit_timestamp"`
	Type            ChangeKind                 `json:"type"`
	Columns         []changeColumn             `json:"columns"`
	Record          map[string]json.RawMessage `json:"record,omitempty"`
	OldRecord       map[string]json.RawMessage `json:"old_record,omitempty"`
	Errors          []string                   `json:"errors"`
}

type changeColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// changeView is how one group of entries sees a change: the caller's role ("" for a
// secret key) and the entries' select.
type changeView struct {
	shape    TableShape
	role     string
	kind     ChangeKind
	sel      []string
	maxBytes int64
}

// deliver queues, on each target channel, one frame per distinct select of its matching
// entries, carrying their ids.
func (c *ChangeSubscriptions) deliver(change Change, shape TableShape, group *changeGroup, verdict ChangeVerdict) {
	role, _ := checkerOf(group.caller)
	matches := verdict.Matches
	for _, target := range group.targets {
		matched := matchedOf(target.entries, matches[:len(target.entries)])
		matches = matches[len(target.entries):]
		for _, entries := range bySelect(matched) {
			view := changeView{
				shape: shape, role: role, kind: change.Kind, sel: entries[0].Select,
				maxBytes: c.deps.Settings.MaxChangePayloadBytes,
			}
			frame := changeFrame(change, view, verdict, idsOf(entries))
			target.channel.session.deliverOn(target.channel.topic, target.channel.joinRef, frame)
		}
	}
}

func matchedOf(entries []ChangeEntry, matches []bool) []ChangeEntry {
	var matched []ChangeEntry
	for i, entry := range entries {
		if matches[i] {
			matched = append(matched, entry)
		}
	}
	return matched
}

// bySelect groups entries by their select, in the order each select first comes.
func bySelect(entries []ChangeEntry) [][]ChangeEntry {
	index := map[string]int{}
	var groups [][]ChangeEntry
	for _, entry := range entries {
		key := selectKeyOf(entry.Select)
		at, found := index[key]
		if !found {
			at = len(groups)
			index[key] = at
			groups = append(groups, nil)
		}
		groups[at] = append(groups[at], entry)
	}
	return groups
}

// selectKeyOf names a select: every column (nil) apart from any list, a list by its
// sorted names.
func selectKeyOf(selected []string) string {
	if selected == nil {
		return ""
	}
	sorted := slices.Sorted(slices.Values(selected))
	return "=" + strings.Join(sorted, ",")
}

func idsOf(entries []ChangeEntry) []uint64 {
	ids := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	return ids
}

func changeFrame(change Change, view changeView, verdict ChangeVerdict, ids []uint64) Frame {
	data := changeData{
		Schema: change.Relation.Schema, Table: change.Relation.Table, Type: change.Kind,
		CommitTimestamp: change.Commit.Time.UTC().Format(commitTimestampLayout),
		Columns:         view.columns(),
	}
	if change.Kind != ChangeDelete {
		data.Record = view.pick(verdict.Record, view.shows)
	}
	if change.Kind != ChangeInsert {
		data.OldRecord = view.oldRecord(verdict)
	}
	data.Errors = view.capped(&data)
	payload, _ := json.Marshal(changePayload{IDs: ids, Data: data})
	return Frame{Event: EventPostgresChanges, Payload: payload}
}

// shows: the column is one the view sends, readable by its role and in its select (the
// primary key always).
func (v changeView) shows(column ShapeColumn) bool {
	isReadable := v.role == "" || column.Readable
	isSelected := v.sel == nil || column.Key || slices.Contains(v.sel, column.Name)
	return isReadable && isSelected
}

func (v changeView) keyOnly(column ShapeColumn) bool { return column.Key && v.shows(column) }

func (v changeView) columns() []changeColumn {
	var columns []changeColumn
	for _, column := range v.shape.Columns {
		if v.shows(column) {
			columns = append(columns, changeColumn{Name: column.Name, Type: column.TypeName})
		}
	}
	return columns
}

func (v changeView) pick(record map[string]json.RawMessage, keep func(ShapeColumn) bool) map[string]json.RawMessage {
	picked := map[string]json.RawMessage{}
	for _, column := range v.shape.Columns {
		value, found := record[column.Name]
		if found && keep(column) {
			picked[column.Name] = value
		}
	}
	return picked
}

// oldRecord is the old row an end user may see: only the key for a delete, which no row
// level security can judge, and for an update of a table it guards; a secret key sees
// what the table's replica identity sent. An update that sent no old row keeps its key.
func (v changeView) oldRecord(verdict ChangeVerdict) map[string]json.RawMessage {
	keyOnly := v.role != "" && (v.kind == ChangeDelete || v.shape.RowSecurity)
	keep := v.shows
	if keyOnly {
		keep = v.keyOnly
	}
	if verdict.OldRecord == nil {
		return v.pick(verdict.Record, v.keyOnly)
	}
	return v.pick(verdict.OldRecord, keep)
}

// capped keeps only the small fields of an event past the change payload cap and names the refusal in errors; nil while within it.
func (v changeView) capped(data *changeData) []string {
	record, _ := json.Marshal(data.Record)
	old, _ := json.Marshal(data.OldRecord)
	if int64(len(record)+len(old)) <= v.maxBytes {
		return nil
	}
	data.Record = smallFields(data.Record)
	data.OldRecord = smallFields(data.OldRecord)
	return []string{codePayloadTooLarge}
}

func smallFields(record map[string]json.RawMessage) map[string]json.RawMessage {
	if record == nil {
		return nil
	}
	kept := map[string]json.RawMessage{}
	for name, value := range record {
		if len(value) <= smallFieldMaxBytes {
			kept[name] = value
		}
	}
	return kept
}
