package realtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/maypok86/otter/v2"
)

// keptGrant is one policy answer and the moment it stops being used.
type keptGrant struct {
	grant   Grant
	expires time.Time
}

// CachedAccess keeps each private channel answer, so a busy channel does not query the
// database on every join: per topic, role and the exact claims, so a fresh token asks
// again, and never past the token's expiry or the cache's life. An error is never kept.
type CachedAccess struct {
	next   ChannelAccess
	life   time.Duration
	now    func() time.Time
	grants *otter.Cache[string, keptGrant]
}

func NewCachedAccess(next ChannelAccess, settings Settings, now func() time.Time) (*CachedAccess, error) {
	grants, err := otter.New(&otter.Options[string, keptGrant]{MaximumSize: int(settings.PolicyCacheEntries)})
	if err != nil {
		return nil, err
	}
	return &CachedAccess{next: next, life: settings.PolicyCacheLife, now: now, grants: grants}, nil
}

func (c *CachedAccess) Check(ctx context.Context, request AccessRequest) (Grant, error) {
	key := cacheKeyOf(request)
	now := c.now()
	if kept, found := c.grants.GetIfPresent(key); found && now.Before(kept.expires) {
		return kept.grant, nil
	}
	grant, err := c.next.Check(ctx, request)
	if err != nil {
		return Grant{}, err
	}
	expires := now.Add(c.life)
	if request.User != nil && request.User.ExpiresAt.Before(expires) {
		expires = request.User.ExpiresAt
	}
	c.grants.Set(key, keptGrant{grant: grant, expires: expires})
	return grant, nil
}

// cacheKeySeparator joins the key's parts; no topic or role holds it.
const cacheKeySeparator = "\n"

func cacheKeyOf(request AccessRequest) string {
	var claims []byte
	if request.User != nil {
		claims = request.User.Claims
	}
	digest := sha256.Sum256(claims)
	return strings.Join([]string{request.Topic, request.Role, hex.EncodeToString(digest[:])}, cacheKeySeparator)
}
