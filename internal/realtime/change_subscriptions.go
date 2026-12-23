package realtime

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ChangeSubscriptionDeps are what the change subscriptions serve with.
type ChangeSubscriptionDeps struct {
	Feed     *ChangeFeed
	Access   ChangeAccess
	Settings Settings
	Log      *slog.Logger
	Now      func() time.Time
}

// channelRef names a socket's channel.
type channelRef struct {
	session *Session
	topic   string
}

// changeChannel is one joined channel's accepted subscriptions.
type changeChannel struct {
	channelRef
	joinRef *string
	entries []ChangeEntry
}

// ChangeSubscriptions are the postgres_changes subscriptions: a join that lists them is
// checked against the database, and Run delivers the feed's changes to them in commit order.
type ChangeSubscriptions struct {
	deps     ChangeSubscriptionDeps
	shapes   *shapeCache
	ids      atomic.Uint64
	mu       sync.Mutex
	channels map[channelRef]*changeChannel
	// rate and checks belong to Run's goroutine alone.
	rate   rateBucket
	checks chan struct{}
}

// NewChangeSubscriptions keeps table shapes within the policy cache's life and size.
func NewChangeSubscriptions(deps ChangeSubscriptionDeps) (*ChangeSubscriptions, error) {
	shapes, err := newShapeCache(deps.Access, deps.Settings)
	if err != nil {
		return nil, err
	}
	return &ChangeSubscriptions{
		deps: deps, shapes: shapes, channels: map[channelRef]*changeChannel{},
		rate:   newRateBucket(deps.Settings.MaxChangesPerSecond, deps.Now()),
		checks: make(chan struct{}, deps.Settings.MaxChangeChecks),
	}, nil
}

// Run delivers the feed's events until ctx ends.
func (c *ChangeSubscriptions) Run(ctx context.Context) {
	for {
		event, ok := c.deps.Feed.next(ctx)
		if !ok {
			return
		}
		switch event.kind {
		case feedChange:
			c.fanOut(ctx, event.change)
		case feedMissed:
			c.tell(c.snapshot(), codeChangesMissed)
		case feedUnavailable:
			c.tell(c.snapshot(), codeChangesUnavailable)
		}
	}
}

func (c *ChangeSubscriptions) snapshot() []*changeChannel {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Collect(maps.Values(c.channels))
}

// tell sends each channel a system error whose message is code.
func (c *ChangeSubscriptions) tell(channels []*changeChannel, code string) {
	for _, told := range channels {
		told.session.deliverOn(told.topic, told.joinRef, changesFrame(told.topic, SystemError, code))
	}
}

// Feature is the join feature that answers config.postgres_changes.
func (c *ChangeSubscriptions) Feature() JoinFeature {
	return JoinFeature{Key: string(EventPostgresChanges), Admit: c.admit, Joined: c.joined, Left: c.left}
}

// admit reads the join's entries and checks each named table for the caller; each
// accepted entry gets an id unique on the server.
func (c *ChangeSubscriptions) admit(ctx context.Context, join FeatureJoin) (FeatureAdmission, string) {
	reader := entryReader{
		filters: filterParser{
			maxInValues: c.deps.Settings.MaxFilterInValues, maxConditions: c.deps.Settings.MaxFilterConditions,
			patterns: join.Caller.Server,
		},
		maxEntries: c.deps.Settings.MaxChangeSubscriptionsPerJoin,
	}
	entries, code := reader.entriesOf(join.Config)
	if code != "" {
		return FeatureAdmission{}, code
	}
	if int64(len(entries)+c.heldElsewhere(join)) > c.deps.Settings.MaxChangeSubscriptions {
		return FeatureAdmission{}, codeTooManyChanges
	}
	reply := make([]replyEntry, 0, len(entries))
	for i := range entries {
		if code := c.admitEntry(ctx, join.Caller, entries[i]); code != "" {
			return FeatureAdmission{}, code
		}
		entries[i].ID = c.ids.Add(1)
		entries[i].reply.ID = entries[i].ID
		reply = append(reply, entries[i].reply)
	}
	return FeatureAdmission{Reply: reply, State: entries}, ""
}

// heldElsewhere counts the socket's subscriptions on its other channels.
func (c *ChangeSubscriptions) heldElsewhere(join FeatureJoin) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for ref, held := range c.channels {
		if ref.session == join.Session && ref.topic != join.Topic {
			count += len(held.entries)
		}
	}
	return count
}

// admitEntry judges one named table: published, its key readable by an end user's role,
// the columns a filter or select names readable, and each filter one its column's type
// takes. A wildcard entry is judged per table as its changes come.
func (c *ChangeSubscriptions) admitEntry(ctx context.Context, caller Caller, entry ChangeEntry) string {
	if !entry.named() {
		return ""
	}
	role, claims := checkerOf(caller)
	shape, err := c.shapes.get(ctx, ShapeRequest{Table: entry.Table, Role: role})
	if err != nil {
		c.logFailure("join", err)
		return codeUnavailable
	}
	switch {
	case !shape.Found || !shape.Published:
		return codeTableNotPublished
	case role != "" && !shape.keyReadable():
		return codeChannelAccessDenied
	case !entry.columnsReadable(shape):
		return codeFilterInvalid
	case role != "" && entry.filtersGuardedDeletes(shape):
		return codeFilterInvalid
	}
	if len(entry.Filters) == 0 {
		return ""
	}
	return c.probeFilters(ctx, ChangeCheck{Table: entry.Table, Shape: shape, Role: role, Claims: claims}, entry.Filters)
}

// probeFilters runs the entry's filters once against a row holding their own values, so
// a value its column's type does not take, an operator the type lacks or a pattern that
// does not compile refuses the join rather than every change after it.
func (c *ChangeSubscriptions) probeFilters(ctx context.Context, check ChangeCheck, filters []ChangeFilter) string {
	row := RowValues{}
	for _, filter := range filters {
		row[filter.Column] = probeValueOf(filter)
	}
	check.New, check.Filtered, check.Filters = row, row, [][]ChangeFilter{filters}
	_, err := c.deps.Access.Check(ctx, check)
	switch {
	case err == nil:
		return ""
	case rejectsValue(err):
		return codeFilterInvalid
	}
	c.logFailure("join", err)
	return codeUnavailable
}

func probeValueOf(filter ChangeFilter) Value {
	switch filter.Operator {
	case FilterIs:
		return Value{State: ValueNull}
	case FilterIn:
		return Value{State: ValueText, Text: filter.Values[0]}
	}
	return Value{State: ValueText, Text: filter.Value}
}

// rejectingClasses are the SQLSTATE classes a filter's own value raises, PostgreSQL 18
// Appendix A: a data exception (a cast, a pattern), a domain's check, and an operator the
// type lacks.
var rejectingClasses = []string{"22", "23", "42"}

func rejectsValue(err error) bool {
	failure := FailureOf(err)
	return len(failure.SQLState) == 5 && slices.Contains(rejectingClasses, failure.SQLState[:2])
}

// checkerOf is who a check runs as: "" for a secret key, which no policy binds; else anon,
// or authenticated with the end user's claims.
func checkerOf(caller Caller) (string, json.RawMessage) {
	switch {
	case caller.Server:
		return "", nil
	case caller.User != nil:
		return RoleAuthenticated, caller.User.Claims
	}
	return RoleAnon, nil
}

// joined registers the channel's accepted entries, then tells the channel whether they are
// live; the session's lock is held.
func (c *ChangeSubscriptions) joined(joined JoinedChannel) {
	entries, _ := joined.Accepted.([]ChangeEntry)
	if len(entries) == 0 {
		return
	}
	ref := channelRef{session: joined.Session, topic: joined.Key.Topic}
	c.mu.Lock()
	c.channels[ref] = &changeChannel{channelRef: ref, joinRef: joined.JoinRef, entries: entries}
	c.mu.Unlock()
	status, message := SystemOK, subscribedMessage
	if !c.deps.Feed.Live() {
		status, message = SystemError, codeChangesUnavailable
	}
	frame := changesFrame(ref.topic, status, message)
	frame.Topic, frame.JoinRef = ref.topic, joined.JoinRef
	joined.Session.enqueue(frame)
}

func (c *ChangeSubscriptions) left(s *Session, topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.channels, channelRef{session: s, topic: topic})
}

// changesFrame is a system frame about a channel's change subscriptions.
func changesFrame(topic string, status SystemStatus, message string) Frame {
	payload, _ := json.Marshal(systemPayload{
		Status: status, Extension: string(EventPostgresChanges), Channel: nameOf(topic), Message: message,
	})
	return Frame{Event: EventSystem, Payload: payload}
}

type systemPayload struct {
	Status    SystemStatus `json:"status"`
	Extension string       `json:"extension"`
	Channel   string       `json:"channel"`
	Message   string       `json:"message"`
}

// logFailure names a failed database read by its class, never its text, which may name a
// host or a login.
func (c *ChangeSubscriptions) logFailure(stage string, err error) {
	failure := FailureOf(err)
	c.deps.Log.Warn("change check failed", "stage", stage, "class", failure.Class, "sqlstate", failure.SQLState)
}
