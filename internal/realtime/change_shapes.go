package realtime

import (
	"context"
	"strings"

	"github.com/maypok86/otter/v2"
)

// shapeCache keeps each table's shape per role for the policy
// cache's life, so a busy table is not read from the catalog on every change; a publish,
// an unpublish or a grant reaches subscriptions within that life. An error is never kept.
type shapeCache struct {
	next  ChangeAccess
	cache *otter.Cache[string, TableShape]
}

func newShapeCache(next ChangeAccess, settings Settings) (*shapeCache, error) {
	cache, err := otter.New(&otter.Options[string, TableShape]{
		MaximumSize:      int(settings.PolicyCacheEntries),
		ExpiryCalculator: otter.ExpiryWriting[string, TableShape](settings.PolicyCacheLife),
	})
	if err != nil {
		return nil, err
	}
	return &shapeCache{next: next, cache: cache}, nil
}

func (c *shapeCache) get(ctx context.Context, request ShapeRequest) (TableShape, error) {
	key := shapeKeyOf(request)
	if shape, found := c.cache.GetIfPresent(key); found {
		return shape, nil
	}
	shape, err := c.next.Shape(ctx, request)
	if err != nil {
		return TableShape{}, err
	}
	c.cache.Set(key, shape)
	return shape, nil
}

// shapeKeySeparator joins a shape key's parts; PostgreSQL names may hold any character
// but NUL, so NUL never appears inside one.
const shapeKeySeparator = "\x00"

func shapeKeyOf(request ShapeRequest) string {
	parts := []string{request.Table.Schema, request.Table.Table, request.Role}
	return strings.Join(parts, shapeKeySeparator)
}
