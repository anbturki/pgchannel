package realtimepg

import (
	"context"
	"crypto/tls"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// Failure wraps a database session's error with its class (a check's, a change feed's), so
// the server logs what kind of failure it met and never the error's text, which may name
// the server or the login.
func Failure(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	failure := &realtime.AccessFailure{Class: classOf(err), Err: err}
	if errors.As(err, &pgErr) {
		failure.SQLState = pgErr.Code
	}
	return failure
}

func classOf(err error) realtime.AccessFailureClass {
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	switch {
	case errors.As(err, &pgErr):
		return realtime.AccessFailureSQL
	case isTLSFailure(err):
		return realtime.AccessFailureTLS
	case errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err):
		return realtime.AccessFailureTimeout
	case errors.As(err, &connectErr):
		return realtime.AccessFailureConnect
	}
	return realtime.AccessFailureOther
}

// isTLSFailure: the server's certificate did not verify, or the TLS exchange broke.
func isTLSFailure(err error) bool {
	var verification *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	return errors.As(err, &verification) || errors.As(err, &record) || errors.As(err, &alert)
}
