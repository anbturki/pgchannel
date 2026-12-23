package realtimepg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// Statements of the change checks, after supabase/realtime's apply_rls and
// subscription_check_filters, written anew. The shape is read with an empty
// search_path, so format_type names every type outside pg_catalog with its schema and a
// check's casts never resolve through the session's path; a check then runs under the
// session's own path, every operator and function in it qualified, so a policy's helper
// functions still find what they expect.
// The typmod -1 keeps char(n) and bit(n) whole: their bare names would cast to one character.
const (
	emptySearchPath = `select pg_catalog.set_config('search_path', '', true)`
	setChangeCaller = `select pg_catalog.set_config('role', $1, true), pg_catalog.set_config('request.jwt.claims', $2, true),
pg_catalog.set_config('request.jwt.claim.role', $1, true)`
	shapeQuery = `select c.relrowsecurity,
  exists(select 1 from pg_catalog.pg_publication_tables p where p.pubname = '` + realtime.Publication + `' and p.schemaname = $1 and p.tablename = $2),
  a.attname::pg_catalog.text, pg_catalog.format_type(a.atttypid, -1), t.typname::pg_catalog.text,
  coalesce(a.attnum = any(i.indkey::pg_catalog.int2[]), false),
  case when $3::pg_catalog.text is null then true
    else pg_catalog.has_column_privilege($3::pg_catalog.text, c.oid, a.attnum, 'SELECT')
      and pg_catalog.has_schema_privilege($3::pg_catalog.text, n.oid, 'USAGE') end
from pg_catalog.pg_class c
join pg_catalog.pg_namespace n on n.oid = c.relnamespace
join pg_catalog.pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
join pg_catalog.pg_type t on t.oid = a.atttypid
left join pg_catalog.pg_index i on i.indrelid = c.oid and i.indisprimary
where n.nspname = $1 and c.relname = $2 and c.relkind in ('r', 'p')
order by a.attnum`
)

// ChangeCheck is realtime.ChangeAccess on the database, through the policy
// check's pool.
type ChangeCheck struct{ DB *sql.DB }

// Shape reads the table's columns, its key, its row level security, whether the
// publication holds it and which columns the role may read; a table it does not find is
// Found false. A failure comes as a *realtime.AccessFailure.
func (p ChangeCheck) Shape(ctx context.Context, request realtime.ShapeRequest) (realtime.TableShape, error) {
	var shape realtime.TableShape
	err := p.inTransaction(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, emptySearchPath); err != nil {
			return err
		}
		var err error
		shape, err = shapeOf(ctx, tx, request)
		return err
	})
	return shape, Failure(err)
}

func shapeOf(ctx context.Context, tx *sql.Tx, request realtime.ShapeRequest) (realtime.TableShape, error) {
	var role any
	if request.Role != "" {
		role = request.Role
	}
	rows, err := tx.QueryContext(ctx, shapeQuery, request.Table.Schema, request.Table.Table, role)
	if err != nil {
		return realtime.TableShape{}, fmt.Errorf("realtimepg: read the table: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var shape realtime.TableShape
	for rows.Next() {
		var column realtime.ShapeColumn
		err := rows.Scan(&shape.RowSecurity, &shape.Published, &column.Name, &column.Type, &column.TypeName, &column.Key, &column.Readable)
		if err != nil {
			return realtime.TableShape{}, err
		}
		shape.Columns = append(shape.Columns, column)
	}
	shape.Found = len(shape.Columns) > 0
	return shape, rows.Err()
}

// Check renders the change, evaluates every filter and, when asked, whether the caller may
// read the row, all in one statement as the caller's role with its claims, rolled back.
func (p ChangeCheck) Check(ctx context.Context, check realtime.ChangeCheck) (realtime.ChangeVerdict, error) {
	var verdict realtime.ChangeVerdict
	err := p.inTransaction(ctx, func(tx *sql.Tx) error {
		if err := setRole(ctx, tx, check); err != nil {
			return err
		}
		var err error
		verdict, err = verdictOf(ctx, tx, check)
		return err
	})
	return verdict, Failure(err)
}

func setRole(ctx context.Context, tx *sql.Tx, check realtime.ChangeCheck) error {
	if check.Role == "" {
		return nil
	}
	if !isCallerRole(check.Role) {
		return errRoleNotAllowed
	}
	claims := anonClaims
	if check.Claims != nil {
		claims = string(check.Claims)
	}
	if _, err := tx.ExecContext(ctx, setChangeCaller, check.Role, claims); err != nil {
		return fmt.Errorf("realtimepg: set the caller: %w", err)
	}
	return nil
}

func verdictOf(ctx context.Context, tx *sql.Tx, check realtime.ChangeCheck) (realtime.ChangeVerdict, error) {
	built, err := buildCheck(check, realtime.IsValues)
	if err != nil {
		return realtime.ChangeVerdict{}, err
	}
	var record, old, matches []byte
	var holds sql.NullBool
	var verdict realtime.ChangeVerdict
	// The text varies with the subscriptions, so caching its plan would only fill the session.
	args := append([]any{pgx.QueryExecModeExec}, built.args...)
	err = tx.QueryRowContext(ctx, built.text.String(), args...).Scan(&record, &old, &matches, &holds)
	if check.Current && errors.Is(err, sql.ErrNoRows) {
		return realtime.ChangeVerdict{Matches: make([]bool, len(check.Filters))}, nil
	}
	if err != nil {
		return realtime.ChangeVerdict{}, fmt.Errorf("realtimepg: check the change: %w", err)
	}
	verdict.Readable, verdict.Overtaken = holds.Bool, holds.Valid && !holds.Bool
	if verdict.Record, err = objectOf(record); err != nil {
		return realtime.ChangeVerdict{}, err
	}
	if verdict.OldRecord, err = objectOf(old); err != nil {
		return realtime.ChangeVerdict{}, err
	}
	return verdict, json.Unmarshal(matches, &verdict.Matches)
}

func objectOf(raw []byte) (map[string]json.RawMessage, error) {
	if raw == nil {
		return nil, nil
	}
	var object map[string]json.RawMessage
	return object, json.Unmarshal(raw, &object)
}

// inTransaction runs work in a read-only transaction, always rolled back.
func (p ChangeCheck) inTransaction(ctx context.Context, work func(tx *sql.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, checkLimit)
	defer cancel()
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	return work(tx)
}
