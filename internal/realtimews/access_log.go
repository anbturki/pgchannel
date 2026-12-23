package realtimews

import (
	"context"
	"log/slog"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// loggedAccess logs each policy check that could not answer under the call's
// logger: its class and SQLSTATE only, never the error's text, which
// may name the server or the login.
type loggedAccess struct {
	next realtime.ChannelAccess
	log  *slog.Logger
}

func (a loggedAccess) Check(ctx context.Context, request realtime.AccessRequest) (realtime.Grant, error) {
	grant, err := a.next.Check(ctx, request)
	if err != nil {
		failure := realtime.FailureOf(err)
		a.log.Warn("policy check failed", "class", failure.Class, "sqlstate", failure.SQLState)
	}
	return grant, err
}
