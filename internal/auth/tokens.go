package auth

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"

	"github.com/anbturki/pgchannel/internal/realtime"
)

const (
	// MinSecretBytes is the shortest HS256 secret (RFC 7518 section 3.2).
	MinSecretBytes = 32
	// maxTokenBytes bounds the work an unverified token causes.
	maxTokenBytes = 8 << 10
	// clockSkew is how far another machine's clock may run ahead. An expired token gets none.
	clockSkew = 30 * time.Second
	roleClaim = "role"
)

var (
	secretAlgorithms = []jose.SignatureAlgorithm{jose.HS256}
	keySetAlgorithms = []jose.SignatureAlgorithm{jose.ES256, jose.ES384, jose.ES512, jose.EdDSA, jose.RS256, jose.PS256}
)

// TokenConfig says how end users' tokens are verified: by Secret or by the key set at
// JWKSURL. Issuer and Audience are checked when set.
type TokenConfig struct {
	Secret   []byte
	JWKSURL  string
	Issuer   string
	Audience string
}

// Tokens is realtime.UserTokens on JSON Web Tokens (RFC 7519, RFC 8725). With neither a
// secret nor a key set it refuses every token.
type Tokens struct {
	config TokenConfig
	keys   *keySet
}

func NewTokens(config TokenConfig) *Tokens {
	tokens := &Tokens{config: config}
	if config.JWKSURL != "" {
		tokens.keys = newKeySet(config.JWKSURL)
	}
	return tokens
}

func (t *Tokens) Verify(ctx context.Context, token string, now time.Time) (realtime.User, error) {
	payload, err := t.payloadOf(ctx, token)
	if err != nil {
		return realtime.User{}, err
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(payload, &members) != nil || members == nil {
		return realtime.User{}, realtime.ErrTokenInvalid
	}
	claims, err := registeredClaims(members)
	if err != nil {
		return realtime.User{}, realtime.ErrTokenInvalid
	}
	if err := t.check(claims, now); err != nil {
		return realtime.User{}, err
	}
	// The policies' role is the server's to say: a token must not name another one.
	members[roleClaim], _ = json.Marshal(realtime.RoleAuthenticated)
	encoded, err := json.Marshal(members)
	if err != nil {
		return realtime.User{}, realtime.ErrTokenInvalid
	}
	return realtime.User{Subject: claims.Subject, Claims: encoded, ExpiresAt: claims.Expiry.Time()}, nil
}

func (t *Tokens) payloadOf(ctx context.Context, token string) ([]byte, error) {
	if len(token) > maxTokenBytes {
		return nil, realtime.ErrTokenInvalid
	}
	if t.keys != nil {
		return t.keys.payloadOf(ctx, token)
	}
	if len(t.config.Secret) == 0 {
		return nil, realtime.ErrTokenInvalid
	}
	signed, err := jose.ParseSignedCompact(token, secretAlgorithms)
	if err != nil {
		return nil, realtime.ErrTokenInvalid
	}
	payload, err := signed.Verify(t.config.Secret)
	if err != nil {
		return nil, realtime.ErrTokenInvalid
	}
	return payload, nil
}

// registeredClaims reads each claim by its exact name, which encoding/json does not do for a
// struct.
func registeredClaims(members map[string]json.RawMessage) (jwt.Claims, error) {
	var claims jwt.Claims
	fields := map[string]any{
		"iss": &claims.Issuer, "sub": &claims.Subject, "aud": &claims.Audience,
		"exp": &claims.Expiry, "nbf": &claims.NotBefore, "iat": &claims.IssuedAt,
	}
	for name, field := range fields {
		raw, present := members[name]
		if !present {
			continue
		}
		if err := json.Unmarshal(raw, field); err != nil {
			return jwt.Claims{}, err
		}
	}
	if claims.Subject == "" || claims.Expiry == nil {
		return jwt.Claims{}, errors.New("auth: a token needs sub and exp")
	}
	return claims, nil
}

func (t *Tokens) check(claims jwt.Claims, now time.Time) error {
	if !now.Before(claims.Expiry.Time()) {
		return realtime.ErrTokenExpired
	}
	expected := jwt.Expected{Issuer: t.config.Issuer, Time: now}
	if t.config.Audience != "" {
		expected.AnyAudience = jwt.Audience{t.config.Audience}
	}
	if claims.ValidateWithLeeway(expected, clockSkew) != nil {
		return realtime.ErrTokenInvalid
	}
	return nil
}

func isKeySetAlgorithm(name string) bool {
	return slices.Contains(keySetAlgorithms, jose.SignatureAlgorithm(name))
}
