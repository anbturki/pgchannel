package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Roles a check runs as.
const (
	RoleAnon          = "anon"
	RoleAuthenticated = "authenticated"
)

// User is an end user a verified token names: its subject, the claims policies read through
// request.jwt.claims, and when the token stops being valid.
type User struct {
	Subject   string
	Claims    json.RawMessage
	ExpiresAt time.Time
}

var (
	ErrTokenInvalid = errors.New("realtime: the user token is not valid")
	ErrTokenExpired = errors.New("realtime: the user token has expired")
	// ErrTokensUnavailable: the keys that verify tokens could not be read.
	ErrTokensUnavailable = errors.New("realtime: the token keys are unavailable")
)

// UserTokens verifies an end user's token, failing with one of the errors above.
type UserTokens interface {
	Verify(ctx context.Context, token string, now time.Time) (User, error)
}

// Extension is what a channel policy decides.
type Extension string

const (
	ExtensionBroadcast Extension = "broadcast"
	ExtensionPresence  Extension = "presence"
)

// Extensions are both, in the order a check asks for them.
var Extensions = []Extension{ExtensionBroadcast, ExtensionPresence}

// AccessRequest is one private channel check.
type AccessRequest struct {
	// Topic is the channel's name without TopicPrefix, what realtime.topic() answers.
	Topic string
	Role  string
	// User is nil for a publishable key alone, which checks as anon.
	User *User
}

// Grant is what the policies let the caller do on the topic, per extension.
type Grant struct {
	Read  []Extension
	Write []Extension
}

// Readable: a channel is joined only when its caller may receive at least one extension.
func (g Grant) Readable() bool { return len(g.Read) > 0 }

// ChannelAccess judges a private channel join against the policies on realtime.messages.
type ChannelAccess interface {
	Check(ctx context.Context, request AccessRequest) (Grant, error)
}
