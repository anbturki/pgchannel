package realtime

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// changeCheckLimit bounds one group's check of one change, beyond the session's own
// statement timeout.
const changeCheckLimit = 10 * time.Second

// changeTarget is one channel's entries a change matched by table and event.
type changeTarget struct {
	channel *changeChannel
	entries []ChangeEntry
}

// changeGroup is the targets of one caller: one role and set of claims, or a secret key,
// judged by one check.
type changeGroup struct {
	caller  Caller
	targets []changeTarget
}

// fanOut delivers one change to the channels whose entries match its table and event: one
// check per caller group, at most MaxChangeChecks at once, and all are judged before the
// next change, so every socket gets changes in commit order.
func (c *ChangeSubscriptions) fanOut(ctx context.Context, change Change) {
	if !deliverable(change.Kind) {
		return
	}
	targets := c.targetsOf(change)
	if len(targets) == 0 || !c.pace(ctx) {
		return
	}
	var judged sync.WaitGroup
	for _, group := range groupsOf(targets) {
		c.checks <- struct{}{}
		judged.Go(func() {
			defer func() { <-c.checks }()
			c.judge(ctx, change, group)
		})
	}
	judged.Wait()
}

// paceInterval is how often a change over the rate tries again.
const paceInterval = 10 * time.Millisecond

// pace waits until the change fits MaxChangesPerSecond: the feed's queue takes the burst, and
// tells every subscriber when it could not. False once ctx ends.
func (c *ChangeSubscriptions) pace(ctx context.Context) bool {
	for !c.rate.take(c.deps.Now(), 1) {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(paceInterval):
		}
	}
	return true
}

func deliverable(kind ChangeKind) bool {
	return kind == ChangeInsert || kind == ChangeUpdate || kind == ChangeDelete
}

func (c *ChangeSubscriptions) targetsOf(change Change) []changeTarget {
	var targets []changeTarget
	for _, subscribed := range c.snapshot() {
		var matched []ChangeEntry
		for _, entry := range subscribed.entries {
			if entry.matches(change) {
				matched = append(matched, entry)
			}
		}
		if len(matched) > 0 {
			targets = append(targets, changeTarget{channel: subscribed, entries: matched})
		}
	}
	return targets
}

// groupsOf groups targets by their socket's caller as it stands now, so a refreshed token's
// claims count from the next change on.
func groupsOf(targets []changeTarget) []*changeGroup {
	byCaller := map[string]*changeGroup{}
	var groups []*changeGroup
	for _, target := range targets {
		caller := target.channel.session.caller()
		key := callerKeyOf(caller)
		group := byCaller[key]
		if group == nil {
			group = &changeGroup{caller: caller}
			byCaller[key] = group
			groups = append(groups, group)
		}
		group.targets = append(group.targets, target)
	}
	return groups
}

// callerKeySeparator joins a caller key's parts; no role or flag holds it.
const callerKeySeparator = "\n"

func callerKeyOf(caller Caller) string {
	role, claims := checkerOf(caller)
	return strings.Join([]string{strconv.FormatBool(caller.Server), role, string(claims)}, callerKeySeparator)
}

// judge checks one change for one group and queues each matching channel's frames: an
// end user sees an insert or update only when its role may read the table's key and its
// row level security lets it read the row now.
func (c *ChangeSubscriptions) judge(ctx context.Context, change Change, group *changeGroup) {
	ctx, cancel := context.WithTimeout(ctx, changeCheckLimit)
	defer cancel()
	role, claims := checkerOf(group.caller)
	table := TableName{Schema: change.Relation.Schema, Table: change.Relation.Table}
	shape, err := c.shapes.get(ctx, ShapeRequest{Table: table, Role: role})
	if err != nil {
		c.missed(group, err)
		return
	}
	isServable := shape.Found && shape.Published && (role == "" || shape.keyReadable())
	if !isServable {
		return
	}
	check := checkOf(change, shape, group, role)
	check.Table, check.Role, check.Claims = table, role, claims
	check.CheckRow = role != "" && shape.RowSecurity && change.Kind != ChangeDelete
	verdict, err := c.check(ctx, check)
	if err != nil {
		c.logFailure("change", err)
		verdict, err = c.recheck(ctx, check)
	}
	if err != nil {
		c.missed(group, err)
		return
	}
	if verdict.Readable {
		c.deliver(change, shape, group, verdict)
		return
	}
	if verdict.Overtaken && change.Kind == ChangeInsert {
		c.tellOvertaken(ctx, check, group)
	}
}

// tellOvertaken tells the entries that listen for inserts alone of an insert held back only
// because its row changed since: the update that overtook it never reaches them. Their
// filters are asked about the row as the caller reads it now, so the notice says nothing
// about the values held back.
func (c *ChangeSubscriptions) tellOvertaken(ctx context.Context, check ChangeCheck, group *changeGroup) {
	var channels []*changeChannel
	check.Filters, check.CheckRow, check.Current = nil, false, true
	for _, target := range group.targets {
		for _, entry := range target.entries {
			if entry.Event == ChangeEventInsert {
				channels = append(channels, target.channel)
				check.Filters = append(check.Filters, entry.Filters)
			}
		}
	}
	if len(channels) == 0 {
		return
	}
	verdict, err := c.check(ctx, check)
	if err != nil {
		c.logFailure("change", err)
		verdict, err = c.recheck(ctx, check)
	}
	if err != nil {
		c.logFailure("change", err)
		c.tell(slices.Compact(channels), codeChangesMissed)
		return
	}
	if !verdict.Readable {
		return
	}
	var told []*changeChannel
	for i, isMatch := range verdict.Matches {
		if isMatch {
			told = append(told, channels[i])
		}
	}
	c.tell(slices.Compact(told), codeChangesMissed)
}

// checkOf is the check's rows and the filters of every matched entry of the group, in
// target then entry order, which deliver reads Matches back in.
func checkOf(change Change, shape TableShape, group *changeGroup, role string) ChangeCheck {
	check := ChangeCheck{Shape: shape}
	check.New, check.Old = rowsOf(change)
	check.Filtered = filteredOf(change.Kind, role, check)
	for _, target := range group.targets {
		for _, entry := range target.entries {
			check.Filters = append(check.Filters, entry.Filters)
		}
	}
	return check
}

// filteredOf is the row filters read: the new row, or the old row of a delete. An end
// user's delete of a table row level security guards keeps only its key, so a table
// guarded after the join refused nothing still answers no filter on another column.
func filteredOf(kind ChangeKind, role string, check ChangeCheck) RowValues {
	if kind != ChangeDelete {
		return check.New
	}
	if role == "" || !check.Shape.RowSecurity {
		return check.Old
	}
	key := RowValues{}
	for _, column := range check.Shape.Columns {
		value, found := check.Old[column.Name]
		if found && column.Key {
			key[column.Name] = value
		}
	}
	return key
}

// rowsOf is a change's new and old rows by column; an update's TOASTed value it did not
// carry is taken from the old row when the old row has it.
func rowsOf(change Change) (RowValues, RowValues) {
	columns := change.Relation.Columns
	old := valuesOf(columns, change.Old)
	if change.New == nil {
		return nil, old
	}
	current := valuesOf(columns, change.New)
	for name, value := range old {
		if _, carried := current[name]; !carried {
			current[name] = value
		}
	}
	return current, old
}

func valuesOf(columns []Column, row Row) RowValues {
	if row == nil {
		return nil
	}
	values := RowValues{}
	for i, value := range row {
		if i < len(columns) && value.State != ValueUnchanged {
			values[columns[i].Name] = value
		}
	}
	return values
}

// missed logs a check that could not answer and tells the group's channels, which would
// otherwise never know of the change.
func (c *ChangeSubscriptions) missed(group *changeGroup, err error) {
	c.logFailure("change", err)
	channels := make([]*changeChannel, 0, len(group.targets))
	for _, target := range group.targets {
		channels = append(channels, target.channel)
	}
	c.tell(channels, codeChangesMissed)
}
