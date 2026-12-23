// Package auth decides who a call is: an API key says which kind of client, a JSON Web Token
// says which end user.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"regexp"
)

// KeyKind is what an API key may do.
type KeyKind string

const (
	// KeyPublishable is a key an app may ship: it acts as anon, or as its end user.
	KeyPublishable KeyKind = "publishable"
	// KeySecret is a server's key: no policy binds it.
	KeySecret KeyKind = "secret"
)

// keyPattern keeps a key long enough not to be guessed and within what a WebSocket
// subprotocol may hold.
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{24,128}$`)

var (
	errKeyShape  = errors.New("an API key must be 24 to 128 letters, digits, hyphens or underscores")
	errKeyShared = errors.New("one API key is both publishable and secret")
)

// Keys are the server's API keys, kept as digests.
type Keys struct {
	digests []keyDigest
}

type keyDigest struct {
	kind   KeyKind
	digest [sha256.Size]byte
}

func NewKeys(publishable, secret []string) (*Keys, error) {
	keys := &Keys{}
	for kind, values := range map[KeyKind][]string{KeyPublishable: publishable, KeySecret: secret} {
		for _, value := range values {
			if !keyPattern.MatchString(value) {
				return nil, errKeyShape
			}
			if held, known := keys.KindOf(value); known && held != kind {
				return nil, errKeyShared
			}
			keys.digests = append(keys.digests, keyDigest{kind: kind, digest: sha256.Sum256([]byte(value))})
		}
	}
	return keys, nil
}

// KindOf is key's kind, false when it is none of the server's. Every digest is compared, each
// in constant time, so the time taken tells nothing.
func (k *Keys) KindOf(key string) (KeyKind, bool) {
	digest := sha256.Sum256([]byte(key))
	var kind KeyKind
	for _, held := range k.digests {
		if subtle.ConstantTimeCompare(held.digest[:], digest[:]) == 1 {
			kind = held.kind
		}
	}
	return kind, kind != ""
}

const generatedBytes = 32

// GenerateSecret is a new random value, safe in a URL.
func GenerateSecret() string {
	random := make([]byte, generatedBytes)
	_, _ = rand.Read(random)
	return base64.RawURLEncoding.EncodeToString(random)
}

// GenerateKey is a new random key of kind.
func GenerateKey(kind KeyKind) string { return string(kind) + "_" + GenerateSecret() }
