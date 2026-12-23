package realtime

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
)

// slotDropLimit bounds dropping the slot at shutdown.
const slotDropLimit = 10 * time.Second

// steadyRead is how long a read has to last for the next failure to count as the first: one
// that fails on the same change each time begins well too.
const steadyRead = 10 * time.Second

// feedEventKind is what the change subscriptions are told.
type feedEventKind uint8

const (
	feedChange feedEventKind = iota
	// feedMissed: changes were lost; fetch afresh.
	feedMissed
	// feedUnavailable: no change comes until feedMissed: another server holds the slot, it is
	// gone and must be made again, or reads keep failing.
	feedUnavailable
)

// ChangeFeedState is what the feed is doing, as readiness tells it.
type ChangeFeedState string

const (
	// FeedStarting: no read has begun yet.
	FeedStarting ChangeFeedState = "starting"
	FeedLive     ChangeFeedState = "live"
	// FeedHeld: another server reads this database's changes.
	FeedHeld ChangeFeedState = "held"
	// FeedFailing: the last read failed; the next is tried after the retry interval.
	FeedFailing ChangeFeedState = "failing"
)

type feedEvent struct {
	kind   feedEventKind
	change Change
}

// ChangeFeedDeps are what the change feed reads and delivers with.
type ChangeFeedDeps struct {
	Source   ChangeSource
	Settings Settings
	Channels *Channels
	Log      *slog.Logger
}

// ChangeFeed reads the database's committed changes for the server's whole life: row
// changes are queued for the change subscriptions, and what realtime.send() wrote goes out
// on its channel. The reader never waits on a subscriber.
type ChangeFeed struct {
	deps   ChangeFeedDeps
	events chan feedEvent
	// overflowed is set when the queue was full and a change was lost.
	overflowed atomic.Bool
	// live is true while a subscriber can count on every later change: from the first read of
	// the slot, through a reconnect, until another reader holds it, it is gone or reads keep
	// failing.
	live atomic.Bool
	// started is set once a read held the slot, so later reads resume it.
	started atomic.Bool
	// through is the last position whose changes were handed on, where a reconnect resumes.
	through atomic.Uint64
	state   atomic.Value
	// readingSince is when the last read began, zero when it did not, and failures the failed
	// reads in a row; both belong to Run.
	readingSince time.Time
	failures     int
}

func NewChangeFeed(deps ChangeFeedDeps) *ChangeFeed {
	feed := &ChangeFeed{deps: deps, events: make(chan feedEvent, deps.Settings.ChangeQueue)}
	feed.state.Store(FeedStarting)
	return feed
}

func (f *ChangeFeed) State() ChangeFeedState {
	state, _ := f.state.Load().(ChangeFeedState)
	return state
}

// Live reports whether changes committed from now on reach their subscribers.
func (f *ChangeFeed) Live() bool { return f.live.Load() }

// Run reads until ctx ends, then drops the slot so an absent server holds back no WAL. A
// failed read is tried again after the retry interval.
func (f *ChangeFeed) Run(ctx context.Context) {
	for ctx.Err() == nil {
		stream := ChangeStream{Fresh: !f.started.Load(), From: f.through.Load()}
		f.readingSince = time.Time{}
		err := f.deps.Source.Stream(ctx, stream, feedSink{feed: f})
		if ctx.Err() != nil {
			break
		}
		f.readFailed(err)
		if !f.waitRetry(ctx) {
			break
		}
	}
	if f.started.Load() {
		f.dropSlot()
	}
}

// readFailed logs a failed read by its class, never its text, which may name a host or a
// login.
func (f *ChangeFeed) readFailed(err error) {
	if !errors.Is(err, ErrChangeSlotHeld) {
		failure := FailureOf(err)
		f.deps.Log.Warn("change feed read failed", "class", failure.Class, "sqlstate", failure.SQLState)
		f.state.Store(FeedFailing)
		if !f.readingSince.IsZero() && time.Since(f.readingSince) >= steadyRead {
			f.failures = 0
		}
		f.failures++
		if f.failures > 1 {
			f.stopServing()
		}
		return
	}
	f.deps.Log.Warn("change slot held by another server")
	f.failures = 0
	f.state.Store(FeedHeld)
	f.stopServing()
	f.started.Store(false)
}

// stopServing tells the subscribers that no change reaches them; Reading tells them to fetch
// afresh.
func (f *ChangeFeed) stopServing() {
	if f.live.Swap(false) {
		f.offer(feedEvent{kind: feedUnavailable})
	}
}

func (f *ChangeFeed) waitRetry(ctx context.Context) bool {
	timer := time.NewTimer(f.deps.Settings.ChangeRetry)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (f *ChangeFeed) dropSlot() {
	ctx, cancel := context.WithTimeout(context.Background(), slotDropLimit)
	defer cancel()
	if err := f.deps.Source.Drop(ctx); err != nil {
		failure := FailureOf(err)
		f.deps.Log.Warn("change slot not dropped", "class", failure.Class, "sqlstate", failure.SQLState)
	}
}

func (f *ChangeFeed) offer(event feedEvent) {
	select {
	case f.events <- event:
	default:
		f.overflowed.Store(true)
	}
}

// next is the next event; after an overflow everything queued is let go and told instead: the
// loss, or that no change comes for now, so no change older than the client's fetch follows.
func (f *ChangeFeed) next(ctx context.Context) (feedEvent, bool) {
	select {
	case <-ctx.Done():
		return feedEvent{}, false
	case event := <-f.events:
		if !f.overflowed.Swap(false) {
			return event, true
		}
	}
	for {
		select {
		case <-f.events:
		default:
			if !f.live.Load() {
				return feedEvent{kind: feedUnavailable}, true
			}
			return feedEvent{kind: feedMissed}, true
		}
	}
}

// feedSink takes what the reader reads.
type feedSink struct{ feed *ChangeFeed }

// Reading: subscribers who joined while the feed was not live were told so; they now fetch
// afresh and count on what follows.
func (s feedSink) Reading() {
	s.feed.started.Store(true)
	s.feed.readingSince = time.Now()
	s.feed.state.Store(FeedLive)
	if s.feed.live.Swap(true) {
		return
	}
	s.feed.deps.Log.Info("change feed live")
	s.feed.offer(feedEvent{kind: feedMissed})
}

func (s feedSink) Through(lsn uint64) { s.feed.through.Store(lsn) }

func (s feedSink) Change(change Change) {
	s.feed.offer(feedEvent{kind: feedChange, change: change})
}

// SlotGone forgets the position too: a restored database may write below it again, and a
// resume from it would skip those changes.
func (s feedSink) SlotGone() {
	s.feed.deps.Log.Warn("change slot gone, making a new one: changes were missed")
	s.feed.through.Store(0)
	s.feed.stopServing()
}

// Message takes a database broadcast. realtime.send() writes it transactional, so a record
// written outside a transaction, which is sent even when its transaction rolls back, is let go.
func (s feedSink) Message(message LogicalMessage) {
	if message.Transactional && message.Prefix == SendMessagePrefix {
		s.feed.broadcastRecord(message.Content)
	}
}
