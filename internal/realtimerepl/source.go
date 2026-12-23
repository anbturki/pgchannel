// Package realtimerepl reads the database's committed changes: realtime.ChangeSource on a logical replication connection (pgx's pgconn in
// walsender mode) and a pgoutput decoder written from the PostgreSQL 18 docs (54.4
// Streaming Replication Protocol, 54.5 Logical Streaming Replication Protocol, 54.9
// Logical Replication Message Formats).
package realtimerepl

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/anbturki/pgchannel/internal/realtime"
	"github.com/anbturki/pgchannel/internal/realtimepg"
)

// replicationParameter puts a session in logical walsender mode, connected to its
// database, where replication commands and SQL both run (54.4).
const (
	replicationParameter = "replication"
	replicationDatabase  = "database"
	// rowSecurityKey off makes a row security policy halt the session rather than run as
	// the feed login, as the docs advise for a role that does not trust every table owner
	// (PostgreSQL 18, 29.11 Security).
	rowSecurityKey = "row_security"
	rowSecurityOff = "off"
)

// slotHashHexLength is how much of the database name's SHA-256 a slot name carries: with
// the prefix it stays within a name's 63 bytes.
const slotHashHexLength = 32

// closeLimit bounds closing a replication connection.
const closeLimit = 5 * time.Second

// Settings shape every stream: the login that reads it, how often the reader confirms what
// it handed on, and the relations one stream keeps.
type Settings struct {
	Database       *pgx.ConnConfig
	StatusInterval time.Duration
	MaxRelations   int
	Now            func() time.Time
}

// Source is realtime.ChangeSource, read as the login that holds REPLICATION; the policy
// check's login, as which policy code runs, never opens a walsender session.
type Source struct {
	settings Settings
}

func NewSource(settings Settings) Source { return Source{settings: settings} }

// slotNameOf is a database's slot, one per database, since slots are named across the whole
// Postgres server.
func slotNameOf(database string) string {
	sum := sha256.Sum256([]byte(database))
	return realtime.SlotPrefix + hex.EncodeToString(sum[:])[:slotHashHexLength]
}

// Stream holds the slot's lock, prepares the slot and reads it until ctx ends or the
// stream fails; a failure comes classed (realtimepg.Failure).
func (s Source) Stream(ctx context.Context, stream realtime.ChangeStream, sink realtime.ChangeSink) error {
	return realtimepg.Failure(s.stream(ctx, stream, sink))
}

func (s Source) stream(ctx context.Context, stream realtime.ChangeStream, sink realtime.ChangeSink) error {
	conn, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn(conn)
	slot := slotCommands{conn: conn, name: slotNameOf(s.settings.Database.Database)}
	if err := slot.lock(ctx); err != nil {
		return err
	}
	if err := s.start(ctx, slot, stream, sink); err != nil {
		return err
	}
	sink.Reading()
	return newStreamReader(conn, s.settings, sink).read(ctx)
}

// start begins streaming: a fresh read starts from a new slot; a later read resumes the
// slot after the stream's From, or makes it again and tells the subscribers to resync when
// it is gone (a new slot starts where it is made, whatever From says).
func (s Source) start(ctx context.Context, slot slotCommands, stream realtime.ChangeStream, sink realtime.ChangeSink) error {
	if stream.Fresh {
		return slot.restart(ctx, realtime.Publication)
	}
	err := slot.start(ctx, realtime.Publication, stream.From)
	if !errors.Is(err, errSlotMissing) {
		return err
	}
	if err := slot.create(ctx); err != nil {
		return err
	}
	sink.Resync()
	return slot.start(ctx, realtime.Publication, slotStart)
}

// Drop removes the slot under its lock, so it never drops one another server now
// reads; a failure comes classed (realtimepg.Failure).
func (s Source) Drop(ctx context.Context) error {
	return realtimepg.Failure(s.drop(ctx))
}

func (s Source) drop(ctx context.Context) error {
	conn, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn(conn)
	slot := slotCommands{conn: conn, name: slotNameOf(s.settings.Database.Database)}
	if err := slot.lock(ctx); err != nil {
		return err
	}
	return slot.drop(ctx)
}

// connect opens a walsender session, with no statement timeout, which would end the stream.
func (s Source) connect(ctx context.Context) (*pgconn.PgConn, error) {
	config := s.settings.Database.Config.Copy()
	delete(config.RuntimeParams, realtimepg.StatementTimeoutKey)
	config.RuntimeParams[replicationParameter] = replicationDatabase
	config.RuntimeParams[rowSecurityKey] = rowSecurityOff
	conn, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("realtimerepl: reach the database: %w", err)
	}
	return conn, nil
}

func closeConn(conn *pgconn.PgConn) {
	ctx, cancel := context.WithTimeout(context.Background(), closeLimit)
	defer cancel()
	_ = conn.Close(ctx)
}
