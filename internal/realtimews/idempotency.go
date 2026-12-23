package realtimews

import (
	"github.com/maypok86/otter/v2"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// keptAnswer is one key's send: the body it was for, and whether it was accepted yet.
type keptAnswer struct {
	fingerprint string
	settled     bool
}

// keptAnswers keeps each key's answer in this server's memory: a retry after a restart
// sends again.
type keptAnswers struct {
	cache *otter.Cache[string, keptAnswer]
}

func newKeptAnswers(settings realtime.Settings) (*keptAnswers, error) {
	cache, err := otter.New(&otter.Options[string, keptAnswer]{
		MaximumSize:      int(settings.IdempotencyEntries),
		ExpiryCalculator: otter.ExpiryWriting[string, keptAnswer](settings.IdempotencyLife),
	})
	if err != nil {
		return nil, err
	}
	return &keptAnswers{cache: cache}, nil
}

// claim takes key for a send of fingerprint: true when this call sends; otherwise the
// answer to give, accepted or the refusal of a reused key or one still sending.
func (k *keptAnswers) claim(key, fingerprint string) (string, bool) {
	kept, fresh := k.cache.SetIfAbsent(key, keptAnswer{fingerprint: fingerprint})
	switch {
	case fresh:
		return "", true
	case kept.fingerprint != fingerprint:
		return codeIdempotencyKeyReused, false
	case !kept.settled:
		return codeIdempotencyInProgress, false
	}
	return "", false
}

// settle keeps an accepted send; a refused one is let go, so a retry is judged afresh and
// refusals never fill the cache.
func (k *keptAnswers) settle(key, fingerprint, code string) {
	if code != "" {
		k.cache.Invalidate(key)
		return
	}
	k.cache.Set(key, keptAnswer{fingerprint: fingerprint, settled: true})
}
