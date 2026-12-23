package realtimews

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/problem"
	"github.com/anbturki/pgchannel/internal/realtime"
)

const (
	codeBodyTooLarge          = "request_body_too_large"
	codeIdempotencyKeyInvalid = "idempotency_key_invalid"
	codeIdempotencyKeyReused  = "idempotency_key_reused"
	codeIdempotencyInProgress = "idempotency_request_in_progress"
	codeUserTokenInvalid      = "user_token_invalid"
	codeTooManyMessages       = "realtime_too_many_messages"

	headerAuthorization  = "Authorization"
	headerIdempotencyKey = "Idempotency-Key"
	bearerScheme         = "Bearer"
	scopeJoiner          = "\n"

	headerVary          = "Vary"
	headerAllowOrigin   = "Access-Control-Allow-Origin"
	headerAllowMethods  = "Access-Control-Allow-Methods"
	headerAllowHeaders  = "Access-Control-Allow-Headers"
	headerExposeHeaders = "Access-Control-Expose-Headers"
	headerMaxAge        = "Access-Control-Max-Age"
	corsHeaders         = "apikey, authorization, content-type, idempotency-key"
	corsMaxAgeSeconds   = 3600
)

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`)

// httpSends serves the HTTP send: the same key and checks as an upgrade, a body of at most
// one frame's size, an optional end user's bearer token and an optional Idempotency-Key.
type httpSends struct {
	config Config
	sender realtime.Sender
	// answers and serverAnswers are apart, so callers with a publishable key cannot push out
	// a secret key's.
	answers       *keptAnswers
	serverAnswers *keptAnswers
}

type sendCall struct {
	body   []byte
	caller realtime.Caller
	key    string
	log    *slog.Logger
}

func newHTTPSends(config Config) (httpSends, error) {
	answers, err := newKeptAnswers(config.Settings)
	if err != nil {
		return httpSends{}, err
	}
	serverAnswers, err := newKeptAnswers(config.Settings)
	if err != nil {
		return httpSends{}, err
	}
	sender := realtime.Sender{
		Settings: config.Settings, Channels: config.Hub.Channels(), Access: config.Access,
		Rates: config.Rates, Now: config.Now,
	}
	return httpSends{config: config, sender: sender, answers: answers, serverAnswers: serverAnswers}, nil
}

func (h httpSends) serve(w http.ResponseWriter, r *http.Request, log *slog.Logger) {
	isAllowed := h.writeCORS(w, r)
	if r.Method == http.MethodOptions {
		h.preflight(w, isAllowed)
		return
	}
	call, code := h.callOf(w, r)
	if code == "" {
		call.log = log
		code = h.keyed(r.Context(), call)
	}
	if code != "" {
		problem.Write(w, code)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// writeCORS lets an allowed origin read the answer, a refusal included.
func (h httpSends) writeCORS(w http.ResponseWriter, r *http.Request) bool {
	header := w.Header()
	header.Set(headerVary, headerOrigin)
	origin := r.Header.Get(headerOrigin)
	if origin == "" || !h.config.allows(origin) {
		return false
	}
	header.Set(headerAllowOrigin, origin)
	header.Set(headerExposeHeaders, headerRequestID)
	return true
}

func (h httpSends) preflight(w http.ResponseWriter, isAllowed bool) {
	if !isAllowed {
		problem.Write(w, codeOriginNotAllowed)
		return
	}
	header := w.Header()
	header.Set(headerAllowMethods, http.MethodPost)
	header.Set(headerAllowHeaders, corsHeaders)
	header.Set(headerMaxAge, strconv.Itoa(corsMaxAgeSeconds))
	w.WriteHeader(http.StatusNoContent)
}

func (h httpSends) callOf(w http.ResponseWriter, r *http.Request) (sendCall, string) {
	if r.Method != http.MethodPost {
		w.Header().Set(headerAllow, http.MethodPost)
		return sendCall{}, codeMethodNotAllowed
	}
	kind, code := h.config.admit(r)
	if code != "" {
		return sendCall{}, code
	}
	key, code := idempotencyKeyOf(r)
	if code != "" {
		return sendCall{}, code
	}
	body, code := readBody(w, r, h.config.Settings.MaxFrameBytes)
	if code != "" {
		return sendCall{}, code
	}
	user, code := h.userOf(r)
	if code != "" {
		return sendCall{}, code
	}
	return sendCall{body: body, caller: realtime.Caller{Server: kind == auth.KeySecret, User: user}, key: key}, ""
}

// keyed sends once per Idempotency-Key: the same key and body answers as before, another
// body is refused.
func (h httpSends) keyed(ctx context.Context, call sendCall) string {
	if call.key == "" {
		return h.send(ctx, call)
	}
	scope := idempotencyScopeOf(call)
	digest := sha256.Sum256(call.body)
	fingerprint := hex.EncodeToString(digest[:])
	answers := h.answers
	if call.caller.Server {
		answers = h.serverAnswers
	}
	if kept, claimed := answers.claim(scope, fingerprint); !claimed {
		return kept
	}
	code := h.send(ctx, call)
	answers.settle(scope, fingerprint, code)
	return code
}

func (h httpSends) send(ctx context.Context, call sendCall) string {
	var request struct {
		Messages []realtime.BatchMessage `json:"messages"`
	}
	if json.Unmarshal(call.body, &request) != nil {
		return codeBadRequest
	}
	sender := h.sender
	sender.Access = loggedAccess{next: h.sender.Access, log: call.log}
	return sender.Send(ctx, realtime.Batch{Caller: call.caller, Messages: request.Messages})
}

// idempotencyScopeOf keeps one caller's keys apart from another's.
func idempotencyScopeOf(call sendCall) string {
	subject := ""
	if call.caller.User != nil {
		subject = call.caller.User.Subject
	}
	return strings.Join([]string{call.key, subject}, scopeJoiner)
}

func idempotencyKeyOf(r *http.Request) (string, string) {
	values := r.Header.Values(headerIdempotencyKey)
	if len(values) == 0 {
		return "", ""
	}
	key := strings.Trim(values[0], `"`)
	if len(values) > 1 || !idempotencyKeyPattern.MatchString(key) {
		return "", codeIdempotencyKeyInvalid
	}
	return key, ""
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, codeBodyTooLarge
	case err != nil:
		return nil, codeBadRequest
	}
	return body, ""
}

// userOf verifies the end user's bearer token (RFC 6750), nil with none.
func (h httpSends) userOf(r *http.Request) (*realtime.User, string) {
	values := r.Header.Values(headerAuthorization)
	if len(values) == 0 {
		return nil, ""
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	if len(values) > 1 || !strings.EqualFold(scheme, bearerScheme) {
		return nil, codeUserTokenInvalid
	}
	user, err := h.config.UserTokens.Verify(r.Context(), strings.TrimSpace(token), h.config.Now())
	if err != nil {
		return nil, realtime.TokenRefusal(err)
	}
	return &user, ""
}

func newRequestID() string { return "req_" + rand.Text() }
