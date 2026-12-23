package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"

	"github.com/anbturki/pgchannel/internal/realtime"
)

const (
	keySetLife = 10 * time.Minute
	// keySetRetry spaces the reads an unknown key id or a failed read causes, so tokens
	// cannot turn every call into a read.
	keySetRetry    = 10 * time.Second
	keySetTimeout  = 5 * time.Second
	maxKeySetBytes = 64 << 10
	keyUse         = "sig"
)

// keySet is the JSON Web Key Set at url (RFC 7517), read when needed and kept keySetLife. An
// unknown key id reads it again, so a rotated key verifies at once; past its life a set that
// cannot be read is not used.
type keySet struct {
	url       string
	client    *http.Client
	mu        sync.RWMutex
	keys      map[string]jose.JSONWebKey
	fetched   time.Time
	attempted time.Time
	failed    bool
	fetching  sync.Mutex
}

func newKeySet(url string) *keySet {
	client := &http.Client{
		Timeout:       keySetTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &keySet{url: url, client: client}
}

func (k *keySet) payloadOf(ctx context.Context, token string) ([]byte, error) {
	signed, err := jose.ParseSignedCompact(token, keySetAlgorithms)
	if err != nil {
		return nil, realtime.ErrTokenInvalid
	}
	header := signed.Signatures[0].Protected
	key, err := k.key(ctx, header.KeyID)
	if err != nil {
		return nil, err
	}
	if key.Algorithm != "" && key.Algorithm != header.Algorithm {
		return nil, realtime.ErrTokenInvalid
	}
	payload, err := signed.Verify(key.Key)
	if err != nil {
		return nil, realtime.ErrTokenInvalid
	}
	return payload, nil
}

func (k *keySet) key(ctx context.Context, id string) (jose.JSONWebKey, error) {
	if key, err, settled := k.kept(id); settled {
		return key, err
	}
	k.fetching.Lock()
	defer k.fetching.Unlock()
	if key, err, settled := k.kept(id); settled {
		return key, err
	}
	k.refresh(ctx)
	key, err, _ := k.kept(id)
	return key, err
}

// kept answers from the last read; settled is false when the set should be read first.
func (k *keySet) kept(id string) (key jose.JSONWebKey, err error, settled bool) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	isFresh := time.Since(k.fetched) < keySetLife
	isRecent := time.Since(k.attempted) < keySetRetry
	key, known := k.keys[id]
	switch {
	case isFresh && known:
		return key, nil, true
	case k.failed:
		return jose.JSONWebKey{}, realtime.ErrTokensUnavailable, isRecent
	}
	return jose.JSONWebKey{}, realtime.ErrTokenInvalid, isRecent
}

func (k *keySet) refresh(ctx context.Context) {
	keys, err := k.fetch(context.WithoutCancel(ctx))
	k.mu.Lock()
	defer k.mu.Unlock()
	k.attempted = time.Now()
	k.failed = err != nil
	if err == nil {
		k.keys = keys
		k.fetched = k.attempted
	}
}

func (k *keySet) fetch(ctx context.Context) (map[string]jose.JSONWebKey, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, k.url, nil)
	if err != nil {
		return nil, err
	}
	response, err := k.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: the key set answered %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxKeySetBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxKeySetBytes {
		return nil, errors.New("auth: the key set is too large")
	}
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, err
	}
	return signingKeys(set.Keys), nil
}

// signingKeys leaves out a key of a kind it does not know (RFC 7517 section 5).
func signingKeys(sent []json.RawMessage) map[string]jose.JSONWebKey {
	keys := make(map[string]jose.JSONWebKey, len(sent))
	for _, raw := range sent {
		var key jose.JSONWebKey
		if json.Unmarshal(raw, &key) != nil {
			continue
		}
		isSigning := key.KeyID != "" && key.IsPublic() && (key.Use == "" || key.Use == keyUse)
		isAllowed := key.Algorithm == "" || isKeySetAlgorithm(key.Algorithm)
		if isSigning && isAllowed {
			keys[key.KeyID] = key
		}
	}
	return keys
}
