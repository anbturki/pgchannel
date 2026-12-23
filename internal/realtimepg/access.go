package realtimepg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// Statements of the probe, the design of supabase/realtime's authorization check: probe rows
// written as the server's login, which its own policy admits; then, as the caller's role with
// its claims and the topic set for the transaction alone, the rows it may read and the rows
// it may write; all rolled back.
const (
	insertProbes = `insert into realtime.messages (topic, extension)
select $1, extension from pg_catalog.unnest($2::pg_catalog.text[]) as extension returning id::pg_catalog.text, extension`
	setCaller = `select pg_catalog.set_config('role', $1, true), pg_catalog.set_config('request.jwt.claims', $2, true),
pg_catalog.set_config('request.jwt.claim.role', $1, true), pg_catalog.set_config('realtime.topic', $3, true)`
	readProbes = `select extension from realtime.messages where id::pg_catalog.text operator(pg_catalog.=) any($1::pg_catalog.text[])`
	writeProbe = `insert into realtime.messages (topic, extension) values ($1, $2)`
	savepoint  = `savepoint realtime_write_probe`
	rollbackTo = `rollback to savepoint realtime_write_probe`
	releasePt  = `release savepoint realtime_write_probe`
	anonClaims = `{"role":"anon"}`
)

// insufficientPrivilege is SQLSTATE 42501, what a row security refusal raises.
const insufficientPrivilege = "42501"

// callerRoles are the only roles a probe runs as; a role is never taken from a request.
var callerRoles = []string{realtime.RoleAnon, realtime.RoleAuthenticated}

var errRoleNotAllowed = errors.New("realtimepg: a probe runs as anon or authenticated only")

// PolicyCheck is realtime.ChannelAccess on the policies of realtime.messages.
type PolicyCheck struct{ DB *sql.DB }

// Check answers the caller's grant; a failure comes as a *realtime.AccessFailure.
func (p PolicyCheck) Check(ctx context.Context, request realtime.AccessRequest) (realtime.Grant, error) {
	grant, err := p.check(ctx, request)
	return grant, Failure(err)
}

func (p PolicyCheck) check(ctx context.Context, request realtime.AccessRequest) (realtime.Grant, error) {
	if !slices.Contains(callerRoles, request.Role) {
		return realtime.Grant{}, errRoleNotAllowed
	}
	ctx, cancel := context.WithTimeout(ctx, checkLimit)
	defer cancel()
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return realtime.Grant{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return probe(ctx, tx, request)
}

func probe(ctx context.Context, tx *sql.Tx, request realtime.AccessRequest) (realtime.Grant, error) {
	ids, err := insertedProbes(ctx, tx, request.Topic)
	if err != nil {
		return realtime.Grant{}, err
	}
	if _, err := tx.ExecContext(ctx, setCaller, request.Role, claimsOf(request), request.Topic); err != nil {
		return realtime.Grant{}, fmt.Errorf("realtimepg: set the caller: %w", err)
	}
	read, err := readable(ctx, tx, ids)
	if err != nil {
		return realtime.Grant{}, err
	}
	write, err := writable(ctx, tx, request.Topic)
	if err != nil {
		return realtime.Grant{}, err
	}
	return realtime.Grant{Read: read, Write: write}, nil
}

func claimsOf(request realtime.AccessRequest) string {
	if request.User == nil {
		return anonClaims
	}
	return string(request.User.Claims)
}

func extensionNames() []string {
	names := make([]string, 0, len(realtime.Extensions))
	for _, extension := range realtime.Extensions {
		names = append(names, string(extension))
	}
	return names
}

func insertedProbes(ctx context.Context, tx *sql.Tx, topic string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, insertProbes, topic, extensionNames())
	if err != nil {
		return nil, fmt.Errorf("realtimepg: write the probes: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id, extension string
		if err := rows.Scan(&id, &extension); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func readable(ctx context.Context, tx *sql.Tx, ids []string) ([]realtime.Extension, error) {
	rows, err := tx.QueryContext(ctx, readProbes, ids)
	if err != nil {
		return nil, fmt.Errorf("realtimepg: read the probes: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var read []realtime.Extension
	for rows.Next() {
		var extension string
		if err := rows.Scan(&extension); err != nil {
			return nil, err
		}
		read = append(read, realtime.Extension(extension))
	}
	return read, rows.Err()
}

// writable inserts one probe per extension, each in its own savepoint: a policy refusal
// leaves that extension out, any other error ends the check.
func writable(ctx context.Context, tx *sql.Tx, topic string) ([]realtime.Extension, error) {
	var write []realtime.Extension
	for _, extension := range realtime.Extensions {
		allowed, err := writes(ctx, tx, topic, extension)
		if err != nil {
			return nil, err
		}
		if allowed {
			write = append(write, extension)
		}
	}
	return write, nil
}

func writes(ctx context.Context, tx *sql.Tx, topic string, extension realtime.Extension) (bool, error) {
	if _, err := tx.ExecContext(ctx, savepoint); err != nil {
		return false, err
	}
	_, err := tx.ExecContext(ctx, writeProbe, topic, string(extension))
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == insufficientPrivilege {
		_, rollbackErr := tx.ExecContext(ctx, rollbackTo)
		return false, rollbackErr
	}
	if err != nil {
		return false, fmt.Errorf("realtimepg: write probe: %w", err)
	}
	_, err = tx.ExecContext(ctx, releasePt)
	return true, err
}
