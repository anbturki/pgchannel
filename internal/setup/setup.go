// Package setup installs what the server needs in a database: the realtime schema, the two
// logins and the publication. Running it again changes nothing but the logins' passwords.
package setup

import (
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/pgchannel/internal/realtime"
)

//go:embed setup.sql
var statements string

const (
	scramIterations = 4096
	scramSaltBytes  = 16
	unlimitedWAL    = "-1"
	// The owner of the database chooses its default search_path, so an admin's session that
	// kept it would run operators and functions the owner planted.
	pinnedSearchPath = "pg_catalog, pg_temp"
)

var (
	errSameLogin     = errors.New("the database URL and the replication URL must name two different logins")
	errOtherDatabase = errors.New("the three URLs must name the same database")
	errPassword      = errors.New("a login's password must be printable ASCII")
)

// Run installs into the database of admin, a superuser or an owner that may create roles
// with REPLICATION, all in one transaction. The logins' names and passwords are those of
// login and feed. The warnings are what the owner should change in Postgres.
func Run(ctx context.Context, admin, login, feed *pgx.ConnConfig) (warnings []string, err error) {
	if login.User == feed.User || login.User == admin.User || feed.User == admin.User {
		return nil, errSameLogin
	}
	if login.Database != admin.Database || feed.Database != admin.Database {
		return nil, errOtherDatabase
	}
	script, err := scriptOf(login, feed)
	if err != nil {
		return nil, err
	}
	admin = admin.Copy()
	admin.RuntimeParams["search_path"] = pinnedSearchPath
	conn, err := pgx.ConnectConfig(ctx, admin)
	if err != nil {
		return nil, fmt.Errorf("connect as the admin: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, script, pgx.QueryExecModeSimpleProtocol)
		return err
	})
	if err != nil {
		return nil, err
	}
	var keptWAL string
	if err := conn.QueryRow(ctx, "select pg_catalog.current_setting('max_slot_wal_keep_size')").Scan(&keptWAL); err != nil {
		return nil, err
	}
	if keptWAL == unlimitedWAL {
		warnings = append(warnings, "max_slot_wal_keep_size is not set: while the server is down after a crash, Postgres keeps every change and can fill the disk")
	}
	return warnings, nil
}

func scriptOf(login, feed *pgx.ConnConfig) (string, error) {
	loginPassword, err := scramVerifier(login.Password)
	if err != nil {
		return "", err
	}
	feedPassword, err := scramVerifier(feed.Password)
	if err != nil {
		return "", err
	}
	return strings.NewReplacer(
		"{{login}}", identifier(login.User), "{{login_text}}", literal(login.User), "{{login_password}}", literal(loginPassword),
		"{{feed}}", identifier(feed.User), "{{feed_text}}", literal(feed.User), "{{feed_password}}", literal(feedPassword),
		"{{database}}", identifier(login.Database),
		"{{publication}}", identifier(realtime.Publication), "{{publication_text}}", literal(realtime.Publication),
		"{{topic_pattern}}", literal(realtime.TopicNamePattern), "{{send_prefix}}", literal(realtime.SendMessagePrefix),
	).Replace(statements), nil
}

func identifier(name string) string { return pgx.Identifier{name}.Sanitize() }

// literal writes an E” string, whose escapes do not depend on standard_conforming_strings.
func literal(value string) string {
	return "E'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(value) + "'"
}

// scramVerifier is what Postgres stores for password (SCRAM-SHA-256, RFC 5803), so the
// password itself never reaches the server's statement log.
func scramVerifier(password string) (string, error) {
	for _, char := range password {
		if char < ' ' || char > '~' {
			return "", errPassword
		}
	}
	salt := make([]byte, scramSaltBytes)
	_, _ = rand.Read(salt)
	salted, err := pbkdf2.Key(sha256.New, password, salt, scramIterations, sha256.Size)
	if err != nil {
		return "", err
	}
	stored := sha256.Sum256(sign(salted, "Client Key"))
	encode := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", scramIterations, encode(salt), encode(stored[:]), encode(sign(salted, "Server Key"))), nil
}

func sign(key []byte, message string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(message))
	return mac.Sum(nil)
}
