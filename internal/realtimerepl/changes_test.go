package realtimerepl_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/pgchannel/internal/config"
	"github.com/anbturki/pgchannel/internal/realtime"
	"github.com/anbturki/pgchannel/internal/realtimepg"
	"github.com/anbturki/pgchannel/internal/realtimerepl"
	"github.com/anbturki/pgchannel/internal/setup"
)

const (
	// adminURLVariable names a throwaway Postgres server with wal_level = logical; the tests
	// create databases and roles in it.
	adminURLVariable = "PGCHANNEL_TEST_ADMIN_URL"
	frameWait        = 15 * time.Second
	testPassword     = "test-password"
)

// world is a database as setup leaves it, with public.items published under an owner-only
// policy, and a server's change feed on it.
type world struct {
	t        *testing.T
	admin    *sql.DB
	settings realtime.Settings
	channels *realtime.Channels
	access   realtime.ChannelAccess
	feature  realtime.JoinFeature
	feed     *realtime.ChangeFeed
}

func newWorld(t *testing.T) *world {
	t.Helper()
	raw := os.Getenv(adminURLVariable)
	if raw == "" {
		t.Skip(adminURLVariable + " is not set; scripts/test.sh sets it")
	}
	name := "pgchannel_test_" + strings.ToLower(rand.Text()[:10])
	server := open(t, raw)
	execAll(t, server, "create database "+name)
	t.Cleanup(func() { execAll(t, server, "drop database "+name+" with (force)") })

	base, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	base.Path = "/" + name
	adminConfig := parse(t, base, nil)
	loginConfig := parse(t, base, url.UserPassword("pgchannel_test_login", testPassword))
	feedConfig := parse(t, base, url.UserPassword("pgchannel_test_feed", testPassword))
	for range 2 {
		if _, err := setup.Run(t.Context(), adminConfig, loginConfig, feedConfig); err != nil {
			t.Fatal(err)
		}
	}
	w := &world{t: t, admin: open(t, base.String()), settings: defaultSettings(t, base)}
	execAll(t, w.admin,
		"create table public.items (id int primary key, name text, owner text)",
		"alter table public.items enable row level security",
		"grant select on public.items to anon, authenticated",
		"create policy own_items on public.items for select to authenticated using (owner = current_setting('request.jwt.claims', true)::jsonb ->> 'sub')",
		"alter publication "+realtime.Publication+" add table public.items",
	)
	w.start(loginConfig, feedConfig)
	return w
}

func (w *world) start(login, feedLogin *pgx.ConnConfig) {
	w.t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	db := realtimepg.Open(login, 2)
	w.channels = realtime.NewHub(10).Channels()
	source := realtimerepl.NewSource(realtimerepl.Settings{
		Database: feedLogin, StatusInterval: time.Second, MaxRelations: 100, Now: time.Now,
	})
	feed := realtime.NewChangeFeed(realtime.ChangeFeedDeps{Source: source, Settings: w.settings, Channels: w.channels, Log: log})
	changes, err := realtime.NewChangeSubscriptions(realtime.ChangeSubscriptionDeps{
		Feed: feed, Access: realtimepg.ChangeCheck{DB: db}, Settings: w.settings, Log: log, Now: time.Now,
	})
	if err != nil {
		w.t.Fatal(err)
	}
	w.feed, w.feature = feed, changes.Feature()
	w.access = realtimepg.PolicyCheck{DB: db}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); feed.Run(ctx) }()
	go changes.Run(ctx)
	w.t.Cleanup(func() { cancel(); <-done; _ = db.Close() })
	w.waitForFeed(realtime.FeedLive)
}

// defaultSettings are the server's own defaults, public channels allowed.
func defaultSettings(t *testing.T, base *url.URL) realtime.Settings {
	t.Helper()
	values := map[string]string{
		"DATABASE_URL": base.String(), "REPLICATION_URL": base.String(),
		"SECRET_KEYS": "secret_for_the_tests_of_this_package", "ALLOW_PUBLIC_CHANNELS": "true",
	}
	loaded, err := config.Load(func(name string) string { return values[strings.TrimPrefix(name, config.Prefix)] })
	if err != nil {
		t.Fatal(err)
	}
	return loaded.Settings
}

func parse(t *testing.T, base *url.URL, user *url.Userinfo) *pgx.ConnConfig {
	t.Helper()
	target := *base
	if user != nil {
		target.User = user
	}
	parsed, err := realtimepg.ParseURL(target.String())
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func open(t *testing.T, raw string) *sql.DB {
	t.Helper()
	parsed, err := realtimepg.ParseURL(raw)
	if err != nil {
		t.Fatal(err)
	}
	db := realtimepg.Open(parsed, 2)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func execAll(t *testing.T, db *sql.DB, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := db.ExecContext(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// users verifies a token naming one of its users.
type users map[string]realtime.User

func (u users) Verify(_ context.Context, token string, _ time.Time) (realtime.User, error) {
	user, found := u[token]
	if !found {
		return realtime.User{}, realtime.ErrTokenInvalid
	}
	return user, nil
}

var testUsers = users{
	"alice of room 1": {Subject: "alice", Claims: json.RawMessage(`{"sub":"alice","room":"room:1"}`), ExpiresAt: time.Now().Add(time.Hour)},
	"alice":           {Subject: "alice", Claims: json.RawMessage(`{"sub":"alice","role":"authenticated"}`), ExpiresAt: time.Now().Add(time.Hour)},
	"bob":             {Subject: "bob", Claims: json.RawMessage(`{"sub":"bob","role":"authenticated"}`), ExpiresAt: time.Now().Add(time.Hour)},
}

func (w *world) session() *realtime.Session {
	w.t.Helper()
	rates, err := realtime.NewRates(w.settings, time.Now())
	if err != nil {
		w.t.Fatal(err)
	}
	return realtime.NewSession(realtime.SessionDeps{
		Channels: w.channels, Access: w.access, Tokens: testUsers, Settings: w.settings,
		Features: []realtime.JoinFeature{w.feature}, Rates: rates, Now: time.Now,
	})
}

// join sends a public join of room:1 listing entry as token's user and answers its reply.
func (w *world) join(session *realtime.Session, token string, entry map[string]string) realtime.Frame {
	w.t.Helper()
	frame, err := json.Marshal(map[string]any{"topic": "realtime:room:1", "event": "phx_join", "ref": "1", "payload": map[string]any{
		"config":       map[string]any{"private": false, "postgres_changes": []map[string]string{entry}},
		"access_token": token,
	}})
	if err != nil {
		w.t.Fatal(err)
	}
	if err := session.Receive(w.t.Context(), frame); err != nil {
		w.t.Fatal(err)
	}
	return nextFrame(w.t, session)
}

// joinLive joins and waits until the subscription is live.
func (w *world) joinLive(token string, entry map[string]string) *realtime.Session {
	w.t.Helper()
	session := w.session()
	if reply := w.join(session, token, entry); !strings.Contains(string(reply.Payload), `"status":"ok"`) {
		w.t.Fatalf("join answered %s", reply.Payload)
	}
	if system := nextFrame(w.t, session); system.Event != realtime.EventSystem || !strings.Contains(string(system.Payload), `"status":"ok"`) {
		w.t.Fatalf("after the join %s %s, want the ok system frame", system.Event, system.Payload)
	}
	return session
}

func nextFrame(t *testing.T, session *realtime.Session) realtime.Frame {
	t.Helper()
	select {
	case frame := <-session.Outbound():
		return frame
	case <-time.After(frameWait):
		t.Fatal("no frame came")
		return realtime.Frame{}
	}
}

// change is what a subscriber gets of one row change.
type change struct{ kind, record, old string }

func assertNextChange(t *testing.T, session *realtime.Session, want change) []string {
	t.Helper()
	frame := nextFrame(t, session)
	var event struct {
		Data struct {
			Type      string                     `json:"type"`
			Columns   []struct{ Name string }    `json:"columns"`
			Record    map[string]json.RawMessage `json:"record"`
			OldRecord map[string]json.RawMessage `json:"old_record"`
		} `json:"data"`
	}
	if err := json.Unmarshal(frame.Payload, &event); err != nil || frame.Event != realtime.EventPostgresChanges {
		t.Fatalf("frame %s %s, want a change", frame.Event, frame.Payload)
	}
	got := change{event.Data.Type, encoded(t, event.Data.Record), encoded(t, event.Data.OldRecord)}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	names := make([]string, 0, len(event.Data.Columns))
	for _, column := range event.Data.Columns {
		names = append(names, column.Name)
	}
	return names
}

func encoded(t *testing.T, record map[string]json.RawMessage) string {
	t.Helper()
	if record == nil {
		return ""
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func itemsEntry(event string) map[string]string {
	return map[string]string{"event": event, "schema": "public", "table": "items"}
}

func TestAUserGetsOnlyTheChangesOfRowsItsPoliciesLetItRead(t *testing.T) {
	w := newWorld(t)
	alice, bob := w.joinLive("alice", itemsEntry("*")), w.joinLive("bob", itemsEntry("*"))
	execAll(t, w.admin,
		"insert into public.items values (1, 'mine', 'alice')",
		"insert into public.items values (2, 'yours', 'bob')",
	)
	assertNextChange(t, alice, change{"INSERT", `{"id":1,"name":"mine","owner":"alice"}`, ""})
	assertNextChange(t, bob, change{"INSERT", `{"id":2,"name":"yours","owner":"bob"}`, ""})
	execAll(t, w.admin, "delete from public.items where id = 1")
	assertNextChange(t, alice, change{"DELETE", "", `{"id":1}`})
}

// No policy judges a delete's old row, so an end user's filter on a column outside the key
// of a guarded table would tell of rows it may not read.
func TestAUsersDeleteFilterOutsideTheKeyOfAGuardedTableIsRefused(t *testing.T) {
	w := newWorld(t)
	for _, event := range []string{"DELETE", "*"} {
		entry := itemsEntry(event)
		entry["filter"] = "owner=eq.bob"
		reply := w.join(w.session(), "alice", entry)
		if !strings.Contains(string(reply.Payload), `"code":"realtime_filter_invalid"`) {
			t.Fatalf("join of %s answered %s, want realtime_filter_invalid", event, reply.Payload)
		}
	}
}

// Of two updates in one transaction, the first's values are gone by the time its row is
// checked, so the user may never have been allowed to read them.
func TestAnUpdateTheRowNoLongerHoldsIsNotDelivered(t *testing.T) {
	w := newWorld(t)
	execAll(t, w.admin, "insert into public.items values (1, 'first', 'alice')")
	alice := w.joinLive("alice", itemsEntry("UPDATE"))
	execAll(t, w.admin, `do $$ begin
		update public.items set name = 'secret' where id = 1;
		update public.items set name = 'public' where id = 1;
	end $$`)
	assertNextChange(t, alice, change{"UPDATE", `{"id":1,"name":"public","owner":"alice"}`, `{"id":1}`})
}

// An insert whose row changed before its check is not delivered. A listener of inserts alone
// would never learn of the row, so it is told to fetch again, but only when it may read the
// row now.
func TestAnOvertakenInsertTellsWhoListensForInsertsAloneToFetchAgain(t *testing.T) {
	w := newWorld(t)
	alice, bob := w.joinLive("alice", itemsEntry("INSERT")), w.joinLive("bob", itemsEntry("INSERT"))
	both := w.joinLive("alice", itemsEntry("*"))
	formerly := itemsEntry("INSERT")
	formerly["filter"] = "name=eq.secret"
	prying := w.joinLive("alice", formerly)
	execAll(t, w.admin,
		`do $$ begin
			insert into public.items values (1, 'secret', 'alice');
			update public.items set name = 'public' where id = 1;
		end $$`,
		"insert into public.items values (2, 'next', 'bob')",
		"insert into public.items values (3, 'secret', 'alice')",
	)
	told := nextFrame(t, alice)
	if told.Event != realtime.EventSystem || !strings.Contains(string(told.Payload), "realtime_changes_missed") {
		t.Fatalf("alice got %s %s, want realtime_changes_missed", told.Event, told.Payload)
	}
	assertNextChange(t, both, change{"UPDATE", `{"id":1,"name":"public","owner":"alice"}`, `{"id":1}`})
	assertNextChange(t, bob, change{"INSERT", `{"id":2,"name":"next","owner":"bob"}`, ""})
	assertNextChange(t, prying, change{"INSERT", `{"id":3,"name":"secret","owner":"alice"}`, ""})
}

func TestAColumnTheRoleMayNotReadIsLeftOut(t *testing.T) {
	w := newWorld(t)
	execAll(t, w.admin,
		"alter table public.items replica identity full",
		"revoke select on public.items from authenticated",
		"grant select (id, owner) on public.items to authenticated",
	)
	alice := w.joinLive("alice", itemsEntry("*"))
	execAll(t, w.admin, "insert into public.items values (1, 'secret', 'alice')", "update public.items set name = 'hidden' where id = 1")
	visible := `{"id":1,"owner":"alice"}`
	columns := assertNextChange(t, alice, change{"INSERT", visible, ""})
	if slices.Contains(columns, "name") {
		t.Fatalf("the columns name one alice may not read: %v", columns)
	}
	assertNextChange(t, alice, change{"UPDATE", visible, `{"id":1}`})
}

// An open transaction keeps the slot's oldest WAL, so writing past the limit loses it.
func TestAfterPostgresGivesUpTheSlotListenersAreToldAndChangesArriveAgain(t *testing.T) {
	w := newWorld(t)
	alice := w.joinLive("alice", itemsEntry("*"))
	execAll(t, w.admin, "alter system set max_slot_wal_keep_size = '16MB'", "select pg_reload_conf()")
	t.Cleanup(func() {
		execAll(t, w.admin, "alter system reset max_slot_wal_keep_size", "select pg_reload_conf()")
	})
	open, err := w.admin.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = open.Rollback() }()
	if _, err := open.ExecContext(t.Context(), "insert into public.items values (1, 'lost', 'alice')"); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		execAll(t, w.admin, "select pg_logical_emit_message(false, 'test', 'wal')", "select pg_switch_wal()")
	}
	execAll(t, w.admin, "checkpoint")
	w.waitForFeed(realtime.FeedFailing)
	if err := open.Rollback(); err != nil {
		t.Fatal(err)
	}
	for _, code := range []string{"realtime_changes_unavailable", "realtime_changes_missed"} {
		if told := nextFrame(t, alice); !strings.Contains(string(told.Payload), code) {
			t.Fatalf("alice got %s %s, want %s", told.Event, told.Payload, code)
		}
	}
	w.waitForFeed(realtime.FeedLive)
	execAll(t, w.admin, "insert into public.items values (2, 'later', 'alice')")
	assertNextChange(t, alice, change{"INSERT", `{"id":2,"name":"later","owner":"alice"}`, ""})
}

func (w *world) waitForFeed(want realtime.ChangeFeedState) {
	w.t.Helper()
	deadline := time.Now().Add(frameWait)
	for w.feed.State() != want {
		if time.Now().After(deadline) {
			w.t.Fatalf("the change feed is %s, want %s", w.feed.State(), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A table's schema is a barrier too, and a fixed-length column must arrive whole.
func TestARoleGetsNothingFromASchemaItMayNotUse(t *testing.T) {
	w := newWorld(t)
	execAll(t, w.admin,
		"create schema hidden",
		"create table hidden.plain (id int primary key)",
		"create table public.codes (id int primary key, code char(3), owner text)",
		"alter table public.codes enable row level security",
		"create policy readable on public.codes for select to authenticated using (true)",
		"grant select on hidden.plain, public.codes to authenticated",
		"alter publication "+realtime.Publication+" add table hidden.plain, public.codes",
	)
	alice := w.joinLive("alice", map[string]string{"event": "*", "schema": "*"})
	execAll(t, w.admin, "insert into hidden.plain values (1)", "insert into public.codes values (1, 'abc', 'x')")
	assertNextChange(t, alice, change{"INSERT", `{"code":"abc","id":1,"owner":"x"}`, ""})
}

// A regular expression can hold the database for seconds a row, and conditions add up.
func TestAUsersCostlyFilterIsRefused(t *testing.T) {
	w := newWorld(t)
	for _, filter := range []string{"name=match.^a", "name=not.imatch.^a", strings.Repeat("id=eq.1,", 10) + "id=eq.1"} {
		entry := itemsEntry("INSERT")
		entry["filter"] = filter
		reply := w.join(w.session(), "alice", entry)
		if !strings.Contains(string(reply.Payload), `"code":"realtime_filter_invalid"`) {
			t.Fatalf("the filter %s answered %s, want realtime_filter_invalid", filter, reply.Payload)
		}
	}
}

// A join on another channel with a token of fewer rights must not extend the rights a
// channel was joined with.
func TestANewTokenInAJoinJudgesTheOtherChannelsAgain(t *testing.T) {
	w := newWorld(t)
	execAll(t, w.admin, `create policy rooms on realtime.messages for select to authenticated
		using (realtime.topic() = current_setting('request.jwt.claims', true)::jsonb ->> 'room')`)
	session := w.session()
	receive := func(topic, token string, private bool) realtime.Frame {
		frame, err := json.Marshal(map[string]any{"topic": topic, "event": "phx_join", "ref": "1", "payload": map[string]any{
			"config": map[string]any{"private": private}, "access_token": token,
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := session.Receive(t.Context(), frame); err != nil {
			t.Fatal(err)
		}
		return nextFrame(t, session)
	}
	if joined := receive("realtime:room:1", "alice of room 1", true); !strings.Contains(string(joined.Payload), `"status":"ok"`) {
		t.Fatalf("the join answered %s", joined.Payload)
	}
	closed := receive("realtime:lobby", "alice", false)
	if closed.Event != realtime.EventClose || closed.Topic != "realtime:room:1" {
		t.Fatalf("after the new token came %s on %s, want room:1 closed", closed.Event, closed.Topic)
	}
}
