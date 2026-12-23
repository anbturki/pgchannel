// Package config reads the server's settings from the environment, each checked against its
// bounds, so a wrong value stops the start instead of the traffic.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/realtime"
	"github.com/anbturki/pgchannel/internal/realtimepg"
)

// Prefix starts every variable's name.
const Prefix = "PGCHANNEL_"

const (
	defaultListen = ":8080"
	listSeparator = ","
	kibibyte      = 1024
	// frameOverheadBytes is room for a frame's own fields around the largest payload.
	frameOverheadBytes = 64 * kibibyte
	statusInterval     = 10 * time.Second
	maxRelations       = 10_000
)

// Config is all the server starts with.
type Config struct {
	Listen         string
	Database       *pgx.ConnConfig
	Replication    *pgx.ConnConfig
	PoolSize       int
	Keys           *auth.Keys
	Tokens         auth.TokenConfig
	AllowedOrigins []string
	DrainTimeout   time.Duration
	Settings       realtime.Settings
	// StatusInterval is how often the change reader confirms its position; MaxRelations the
	// tables one stream keeps.
	StatusInterval time.Duration
	MaxRelations   int
}

// Load reads the server's configuration, naming every variable that is wrong.
func Load(getenv func(string) string) (Config, error) {
	r := &reader{getenv: getenv}
	config := Config{
		Listen:         r.text("LISTEN", defaultListen),
		Database:       r.database("DATABASE_URL"),
		Replication:    r.database("REPLICATION_URL"),
		PoolSize:       int(r.number("DATABASE_POOL_SIZE", 10, 2, 500)),
		Keys:           r.keys(),
		Tokens:         r.tokens(),
		AllowedOrigins: r.origins("ALLOWED_ORIGINS"),
		DrainTimeout:   r.seconds("DRAIN_TIMEOUT_SECONDS", 20, 1, 600),
		Settings:       r.settings(),
		StatusInterval: statusInterval,
		MaxRelations:   maxRelations,
	}
	return config, errors.Join(r.problems...)
}

// LoadSetup reads what setup needs: the admin's URL and the two logins'.
func LoadSetup(getenv func(string) string) (admin, login, feed *pgx.ConnConfig, err error) {
	r := &reader{getenv: getenv}
	admin, login, feed = r.database("ADMIN_URL"), r.database("DATABASE_URL"), r.database("REPLICATION_URL")
	return admin, login, feed, errors.Join(r.problems...)
}

type reader struct {
	getenv   func(string) string
	problems []error
}

func (r *reader) refuse(name, reason string) {
	r.problems = append(r.problems, fmt.Errorf("%s%s: %s", Prefix, name, reason))
}

func (r *reader) text(name, fallback string) string {
	if value := strings.TrimSpace(r.getenv(Prefix + name)); value != "" {
		return value
	}
	return fallback
}

func (r *reader) number(name string, fallback, least, most int64) int64 {
	raw := r.text(name, "")
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < least || value > most {
		r.refuse(name, fmt.Sprintf("want a whole number from %d to %d", least, most))
		return fallback
	}
	return value
}

func (r *reader) seconds(name string, fallback, least, most int64) time.Duration {
	return time.Duration(r.number(name, fallback, least, most)) * time.Second
}

func (r *reader) flag(name string) bool {
	raw := r.text(name, "false")
	value, err := strconv.ParseBool(raw)
	if err != nil {
		r.refuse(name, "want true or false")
	}
	return value
}

func (r *reader) list(name string) []string {
	var values []string
	for _, value := range strings.Split(r.text(name, ""), listSeparator) {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			values = append(values, trimmed)
		}
	}
	return values
}

func (r *reader) database(name string) *pgx.ConnConfig {
	raw := r.text(name, "")
	if raw == "" {
		r.refuse(name, "is required")
		return nil
	}
	config, err := realtimepg.ParseURL(raw)
	if err != nil {
		r.refuse(name, err.Error())
	}
	return config
}

func (r *reader) keys() *auth.Keys {
	const publishable, secret = "PUBLISHABLE_KEYS", "SECRET_KEYS"
	keys, err := auth.NewKeys(r.list(publishable), r.list(secret))
	if err != nil {
		r.refuse(publishable+" or "+Prefix+secret, err.Error())
		return nil
	}
	if len(r.list(publishable))+len(r.list(secret)) == 0 {
		r.refuse(publishable+" or "+Prefix+secret, "at least one key is required; the keys command prints a new pair")
	}
	return keys
}

func (r *reader) tokens() auth.TokenConfig {
	const secret, jwks, issuer = "JWT_SECRET", "JWT_JWKS_URL", "JWT_ISSUER"
	config := auth.TokenConfig{
		Secret: []byte(r.text(secret, "")), JWKSURL: r.text(jwks, ""),
		Issuer: r.text(issuer, ""), Audience: r.text("JWT_AUDIENCE", ""),
	}
	if len(config.Secret) > 0 && config.JWKSURL != "" {
		r.refuse(secret, "set this or "+Prefix+jwks+", not both")
	}
	if len(config.Secret) > 0 && len(config.Secret) < auth.MinSecretBytes {
		r.refuse(secret, fmt.Sprintf("want at least %d bytes", auth.MinSecretBytes))
	}
	if config.JWKSURL == "" {
		return config
	}
	if !isSafeKeySetURL(config.JWKSURL, r.flag("JWT_JWKS_ALLOW_HTTP")) {
		r.refuse(jwks, "want an https:// URL; plain http needs "+Prefix+"JWT_JWKS_ALLOW_HTTP=true")
	}
	if config.Issuer == "" {
		r.refuse(issuer, "is required with "+Prefix+jwks)
	}
	return config
}

func isSafeKeySetURL(raw string, allowHTTP bool) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return false
	}
	return parsed.Scheme == "https" || (parsed.Scheme == "http" && allowHTTP)
}

func (r *reader) origins(name string) []string {
	origins := r.list(name)
	isWrong := func(origin string) bool {
		if origin == "*" {
			return false
		}
		parsed, err := url.Parse(origin)
		return err != nil || parsed.Scheme == "" || parsed.Host == "" || origin != parsed.Scheme+"://"+parsed.Host
	}
	if slices.ContainsFunc(origins, isWrong) {
		r.refuse(name, "want origins such as https://app.example.com, or *")
	}
	return origins
}

func (r *reader) settings() realtime.Settings {
	settings := realtime.Settings{
		AllowPublicChannels: r.flag("ALLOW_PUBLIC_CHANNELS"),

		HeartbeatTimeout:         r.seconds("HEARTBEAT_TIMEOUT_SECONDS", 60, 10, 600),
		MaxConnections:           r.number("MAX_CONNECTIONS", 10_000, 1, 1_000_000),
		MaxChannelsPerConnection: r.number("MAX_CHANNELS_PER_CONNECTION", 100, 1, 1_000),
		SendQueueFrames:          r.number("SEND_QUEUE_FRAMES", 256, 16, 10_000),

		SendQueueBytes: r.number("SEND_QUEUE_KIB", 4_096, 64, 1_000_000) * kibibyte,

		MaxMessagesPerSecond:       r.number("MAX_MESSAGES_PER_SECOND", 10_000, 1, 1_000_000),
		MaxJoinsPerSecond:          r.number("MAX_JOINS_PER_SECOND", 1_000, 1, 1_000_000),
		MaxPresenceEventsPerSecond: r.number("MAX_PRESENCE_EVENTS_PER_SECOND", 1_000, 1, 1_000_000),
		MaxSenderMessagesPerSecond: r.number("MAX_SENDER_MESSAGES_PER_SECOND", 100, 1, 100_000),
		MaxPrivateJoinsPerSecond:   r.number("MAX_SENDER_PRIVATE_JOINS_PER_SECOND", 10, 1, 1_000),

		MaxBroadcastPayloadBytes: r.number("MAX_BROADCAST_PAYLOAD_KIB", 256, 1, 10_000) * kibibyte,
		BroadcastEventMaxLength:  255,
		MaxBatchMessages:         r.number("MAX_BATCH_MESSAGES", 100, 1, 1_000),
		MaxSenders:               10_000,
		IdempotencyLife:          r.seconds("IDEMPOTENCY_SECONDS", 86_400, 60, 604_800),
		IdempotencyEntries:       r.number("IDEMPOTENCY_ENTRIES", 10_000, 1, 1_000_000),

		MaxPresencePayloadBytes:   r.number("MAX_PRESENCE_PAYLOAD_KIB", 4, 1, 64) * kibibyte,
		MaxPresenceKeysPerObject:  r.number("MAX_PRESENCE_KEYS", 10, 1, 100),
		MaxPresenceCallsPerWindow: r.number("MAX_PRESENCE_CALLS", 5, 1, 1_000),
		PresenceCallWindow:        r.seconds("PRESENCE_CALLS_WINDOW_SECONDS", 30, 1, 3_600),

		PolicyCacheLife:    r.seconds("POLICY_CACHE_SECONDS", 60, 1, 3_600),
		PolicyCacheEntries: r.number("POLICY_CACHE_ENTRIES", 10_000, 1, 1_000_000),

		MaxChangesPerSecond:           r.number("MAX_CHANGES_PER_SECOND", 1_000, 1, 100_000),
		ChangeQueue:                   r.number("CHANGE_QUEUE", 10_000, 1, 1_000_000),
		ChangeRetry:                   r.seconds("CHANGE_RETRY_SECONDS", 5, 1, 300),
		MaxChangeSubscriptionsPerJoin: r.number("MAX_CHANGE_SUBSCRIPTIONS_PER_JOIN", 100, 1, 1_000),
		MaxChangeSubscriptions:        r.number("MAX_CHANGE_SUBSCRIPTIONS_PER_CONNECTION", 200, 1, 10_000),
		MaxFilterConditions:           r.number("MAX_FILTER_CONDITIONS", 10, 1, 100),
		MaxFilterInValues:             r.number("MAX_FILTER_IN_VALUES", 100, 1, 1_000),
		MaxChangePayloadBytes:         r.number("MAX_CHANGE_PAYLOAD_KIB", 1_024, 1, 10_000) * kibibyte,
		MaxChangeChecks:               r.number("MAX_CHANGE_CHECKS", 4, 1, 100),
	}
	settings.MaxFrameBytes = settings.MaxBroadcastPayloadBytes + frameOverheadBytes
	return settings
}

// HealthURL is where the server's own health check answers, for a check run beside it.
func HealthURL(getenv func(string) string, path string) (string, error) {
	r := &reader{getenv: getenv}
	_, port, err := net.SplitHostPort(r.text("LISTEN", defaultListen))
	if err != nil {
		return "", err
	}
	return "http://" + net.JoinHostPort("127.0.0.1", port) + path, nil
}
