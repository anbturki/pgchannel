package auth_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/realtime"
)

const issuer = "https://issuer.example"

func TestTokensOfAKeySetAreTakenOnlyWhenItsKeySignedThem(t *testing.T) {
	key, stranger := newKey(t), newKey(t)
	var isDown atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if isDown.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{
			map[string]string{"kty": "AKP", "kid": "of an unknown kind"},
			jose.JSONWebKey{Key: key.Public(), KeyID: "current", Algorithm: string(jose.ES256), Use: "sig"},
		}})
	}))
	defer server.Close()
	config := auth.TokenConfig{JWKSURL: server.URL, Issuer: issuer, Audience: "app"}
	tokens := auth.NewTokens(config)
	now := time.Now()
	claims := func(change func(map[string]any)) map[string]any {
		all := map[string]any{"iss": issuer, "aud": "app", "sub": "ana", "exp": now.Add(time.Hour).Unix(), "role": "postgres", "team": 7}
		change(all)
		return all
	}
	same := func(map[string]any) {}
	publicDER, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}

	user, err := tokens.Verify(t.Context(), sign(t, jose.ES256, key, "current", claims(same)), now)
	if err != nil || user.Subject != "ana" {
		t.Fatalf("a good token answered %+v, %v", user, err)
	}
	var taken map[string]any
	if err := json.Unmarshal(user.Claims, &taken); err != nil || taken["role"] != "authenticated" || taken["team"] != 7.0 {
		t.Fatalf("claims %s, want the role authenticated and the other claims kept", user.Claims)
	}

	refused := map[string]struct {
		token string
		want  error
	}{
		"another key":                   {sign(t, jose.ES256, stranger, "current", claims(same)), realtime.ErrTokenInvalid},
		"an unknown key id":             {sign(t, jose.ES256, stranger, "other", claims(same)), realtime.ErrTokenInvalid},
		"the public key as HMAC secret": {sign(t, jose.HS256, publicDER, "current", claims(same)), realtime.ErrTokenInvalid},
		"another issuer":                {sign(t, jose.ES256, key, "current", claims(func(c map[string]any) { c["iss"] = "https://other.example" })), realtime.ErrTokenInvalid},
		"another audience":              {sign(t, jose.ES256, key, "current", claims(func(c map[string]any) { c["aud"] = "other" })), realtime.ErrTokenInvalid},
		"no subject":                    {sign(t, jose.ES256, key, "current", claims(func(c map[string]any) { delete(c, "sub") })), realtime.ErrTokenInvalid},
		"no expiry":                     {sign(t, jose.ES256, key, "current", claims(func(c map[string]any) { delete(c, "exp") })), realtime.ErrTokenInvalid},
		"an expired token":              {sign(t, jose.ES256, key, "current", claims(func(c map[string]any) { c["exp"] = now.Add(-time.Second).Unix() })), realtime.ErrTokenExpired},
	}
	for name, refusal := range refused {
		if _, err := tokens.Verify(t.Context(), refusal.token, now); !errors.Is(err, refusal.want) {
			t.Errorf("%s answered %v, want %v", name, err, refusal.want)
		}
	}

	isDown.Store(true)
	if _, err := auth.NewTokens(config).Verify(t.Context(), sign(t, jose.ES256, key, "current", claims(same)), now); !errors.Is(err, realtime.ErrTokensUnavailable) {
		t.Errorf("with the key set down the answer is %v, want %v", err, realtime.ErrTokensUnavailable)
	}
}

func newKey(t *testing.T) crypto.Signer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func sign(t *testing.T, algorithm jose.SignatureAlgorithm, key any, id string, claims map[string]any) string {
	t.Helper()
	options := (&jose.SignerOptions{}).WithHeader("kid", id)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: algorithm, Key: key}, options)
	if err != nil {
		t.Fatal(err)
	}
	token, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}
