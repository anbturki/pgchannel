// Package realtimews serves the protocol over WebSocket (RFC 6455) and its HTTP send: the
// checks before an upgrade, the upgrade, and each socket's reader and writer.
package realtimews

import (
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/problem"
	"github.com/anbturki/pgchannel/internal/realtime"
)

const (
	codeUnavailable        = "unavailable"
	codeNotFound           = "not_found"
	codeMethodNotAllowed   = "method_not_allowed"
	codeKeyRequired        = "api_key_required"
	codeKeyInvalid         = "api_key_invalid"
	codeKeyInURL           = "api_key_in_url"
	codeVersionUnsupported = "realtime_version_unsupported"
	codeOriginNotAllowed   = "cors_origin_not_allowed"
	codeTooManyConnections = "realtime_too_many_connections"
	codeUpgradeRequired    = "realtime_upgrade_required"
	codeBadRequest         = "bad_request"

	headerAllow        = "Allow"
	headerOrigin       = "Origin"
	headerAPIKey       = "Apikey"
	headerSubprotocols = "Sec-WebSocket-Protocol"
	headerRequestID    = "X-Request-Id"
	keyParameter       = "apikey"
	anyOrigin          = "*"
	nullOrigin         = "null"
)

// Config is what the handler serves with.
type Config struct {
	Hub        *realtime.Hub
	Keys       *auth.Keys
	Access     realtime.ChannelAccess
	UserTokens realtime.UserTokens
	// Changes answers a join's config.postgres_changes.
	Changes realtime.JoinFeature
	Rates   *realtime.Rates
	// AllowedOrigins are the browser origins served, "*" for any.
	AllowedOrigins []string
	Settings       realtime.Settings
	Log            *slog.Logger
	Now            func() time.Time
}

// Handler answers the WebSocket path and the HTTP send path, nothing else: every refusal is
// an RFC 9457 problem before the upgrade.
func Handler(config Config) (http.Handler, error) {
	sends, err := newHTTPSends(config)
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := newRequestID()
		w.Header().Set(headerRequestID, requestID)
		log := config.Log.With("requestId", requestID)
		switch r.URL.Path {
		case realtime.BroadcastPath:
			sends.serve(w, r, log)
		case realtime.WebsocketPath:
			config.serveUpgrade(w, r, log)
		default:
			problem.Write(w, codeNotFound)
		}
	}), nil
}

func (c Config) serveUpgrade(w http.ResponseWriter, r *http.Request, log *slog.Logger) {
	if r.Method != http.MethodGet {
		w.Header().Set(headerAllow, http.MethodGet)
		problem.Write(w, codeMethodNotAllowed)
		return
	}
	code := handshakeRefusal(w, r)
	var kind auth.KeyKind
	if code == "" {
		kind, code = c.admit(r)
	}
	if code != "" {
		problem.Write(w, code)
		return
	}
	c.serveSocket(w, r, kind == auth.KeySecret, log)
}

// admit checks the call's key, protocol version and browser origin.
func (c Config) admit(r *http.Request) (auth.KeyKind, string) {
	if r.URL.Query().Has(keyParameter) {
		return "", codeKeyInURL
	}
	key := keyOf(r)
	if key == "" {
		return "", codeKeyRequired
	}
	kind, known := c.Keys.KindOf(key)
	if !known {
		return "", codeKeyInvalid
	}
	query := r.URL.Query()
	if query.Has(realtime.VersionParameter) && query.Get(realtime.VersionParameter) != realtime.ProtocolVersion {
		return "", codeVersionUnsupported
	}
	if c.Hub.Draining() {
		return "", codeUnavailable
	}
	// A browser always names its origin, so a call without one is a server's.
	if origin := r.Header.Get(headerOrigin); origin != "" && !c.allows(origin) {
		return "", codeOriginNotAllowed
	}
	return kind, ""
}

// keyOf is the call's API key: its header, or the subprotocol a browser sends it as, since a
// browser cannot set a WebSocket's headers.
func keyOf(r *http.Request) string {
	if key := r.Header.Get(headerAPIKey); key != "" {
		return key
	}
	for _, value := range r.Header.Values(headerSubprotocols) {
		for _, offered := range strings.Split(value, headerListSeparator) {
			if key, isKey := strings.CutPrefix(strings.TrimSpace(offered), realtime.APIKeySubprotocolPrefix); isKey {
				return key
			}
		}
	}
	return ""
}

// allows: a "null" origin is any sandboxed page's, so only "*" admits it.
func (c Config) allows(origin string) bool {
	if slices.Contains(c.AllowedOrigins, anyOrigin) {
		return true
	}
	return origin != nullOrigin && slices.Contains(c.AllowedOrigins, origin)
}
