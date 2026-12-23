// Package realtimepg judges channels and row changes against the database's own policies and
// privileges: realtime.ChannelAccess and realtime.ChangeAccess on one bounded pool.
package realtimepg

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	// applicationName names the server's sessions in pg_stat_activity.
	applicationName  = "pgchannel"
	connectTimeout   = 5 * time.Second
	statementTimeout = 5 * time.Second
	idleClose        = time.Minute
	// checkLimit bounds one check whole, the wait for a free session included.
	checkLimit = 10 * time.Second

	sslModeParameter = "sslmode"
	sslVerifyFull    = "verify-full"
	sslDisable       = "disable"
)

// sslModes are the TLS modes a session takes: verified, or none on a private network; never
// encrypted and unverified, which looks safe and is not.
var sslModes = []string{sslVerifyFull, sslDisable}

// StatementTimeoutKey is the session parameter a replication session must not carry.
const StatementTimeoutKey = "statement_timeout"

// ParseURL reads a postgres:// URL. Without an sslmode it is verify-full. No error names the
// URL, which holds a password.
func ParseURL(raw string) (*pgx.ConnConfig, error) {
	parsed, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(parsed.Scheme, "postgres") || parsed.Hostname() == "" {
		return nil, errors.New("not a postgres:// URL")
	}
	query := parsed.Query()
	if !query.Has(sslModeParameter) {
		query.Set(sslModeParameter, sslVerifyFull)
	}
	if !slices.Contains(sslModes, query.Get(sslModeParameter)) {
		return nil, fmt.Errorf("sslmode must be one of %v", sslModes)
	}
	parsed.RawQuery = query.Encode()
	config, err := pgx.ParseConfig(parsed.String())
	if err != nil {
		return nil, errors.New("the postgres:// URL holds a value that is not valid")
	}
	if config.User == "" || config.Password == "" || config.Database == "" {
		return nil, errors.New("the postgres:// URL must name a user, a password and a database")
	}
	config.ConnectTimeout = connectTimeout
	config.RuntimeParams["application_name"] = applicationName
	config.RuntimeParams[StatementTimeoutKey] = strconv.FormatInt(statementTimeout.Milliseconds(), 10)
	return config, nil
}

// Open is a pool of at most size sessions; it connects on first use.
func Open(config *pgx.ConnConfig, size int) *sql.DB {
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(size)
	db.SetMaxIdleConns(size)
	db.SetConnMaxIdleTime(idleClose)
	return db
}
