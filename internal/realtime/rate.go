package realtime

import (
	"sync"
	"time"

	"github.com/maypok86/otter/v2"
)

// rateBucket is a token bucket: it holds at most burst actions and refills at perSecond.
type rateBucket struct {
	perSecond float64
	burst     float64
	tokens    float64
	last      time.Time
}

// newRateBucket holds a second's worth of actions.
func newRateBucket(perSecond int64, now time.Time) rateBucket {
	return newBurstBucket(perSecond, perSecond, now)
}

func newBurstBucket(perSecond, burst int64, now time.Time) rateBucket {
	return rateBucket{perSecond: float64(perSecond), burst: float64(burst), tokens: float64(burst), last: now}
}

// take spends count actions at once, none when fewer are left.
func (b *rateBucket) take(now time.Time, count int) bool {
	elapsed := max(0, now.Sub(b.last).Seconds())
	b.last = now
	b.tokens = min(b.burst, b.tokens+elapsed*b.perSecond)
	if b.tokens < float64(count) {
		return false
	}
	b.tokens -= float64(count)
	return true
}

// rateKind is what a server-wide rate counts.
type rateKind uint8

const (
	rateMessages rateKind = iota
	rateJoins
	// rateRegrants counts channels judged again under a new token, apart from joins, so
	// refreshes cannot use up the joins of others.
	rateRegrants
	ratePresence
)

// sharedRate is one server-wide rate. Secret keys have their own, so callers with a
// publishable key, which is public, cannot spend the owner's.
type sharedRate struct {
	kind   rateKind
	server bool
}

// bucketIdleLife is how long an idle HTTP sender's bucket is kept: a bucket idle for a
// second is full again, so forgetting it changes nothing.
const bucketIdleLife = time.Second

// Rates count the server's joins, presence calls and messages, and each HTTP sender's
// messages, against Settings.
type Rates struct {
	settings Settings
	mu       sync.Mutex
	shared   map[sharedRate]*rateBucket
	senders  *otter.Cache[string, rateBucket]
}

func NewRates(settings Settings, now time.Time) (*Rates, error) {
	senders, err := otter.New(&otter.Options[string, rateBucket]{
		MaximumSize:      int(settings.MaxSenders),
		ExpiryCalculator: otter.ExpiryWriting[string, rateBucket](bucketIdleLife),
	})
	if err != nil {
		return nil, err
	}
	perSecond := map[rateKind]int64{
		rateMessages: settings.MaxMessagesPerSecond,
		rateJoins:    settings.MaxJoinsPerSecond,
		rateRegrants: settings.MaxJoinsPerSecond,
		ratePresence: settings.MaxPresenceEventsPerSecond,
	}
	shared := map[sharedRate]*rateBucket{}
	for kind, rate := range perSecond {
		for _, server := range []bool{true, false} {
			bucket := newRateBucket(rate, now)
			shared[sharedRate{kind: kind, server: server}] = &bucket
		}
	}
	return &Rates{settings: settings, shared: shared, senders: senders}, nil
}

func (r *Rates) take(rate sharedRate, count int, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.shared[rate].take(now, count)
}

// takeSend spends count messages of an HTTP sender, then of the server.
func (r *Rates) takeSend(caller Caller, count int, now time.Time) bool {
	if !caller.Server && !r.takeSender(caller, count, now) {
		return false
	}
	return r.take(sharedRate{kind: rateMessages, server: caller.Server}, count, now)
}

func (r *Rates) takeSender(caller Caller, count int, now time.Time) bool {
	subject := ""
	if caller.User != nil {
		subject = caller.User.Subject
	}
	taken := false
	r.senders.Compute(subject, func(kept rateBucket, found bool) (rateBucket, otter.ComputeOp) {
		bucket := kept
		if !found {
			bucket = newRateBucket(r.settings.senderRate(false), now)
		}
		taken = bucket.take(now, count)
		return bucket, otter.WriteOp
	})
	return taken
}

// takeShared spends one action of kind from the server's rate.
func (s *Session) takeShared(kind rateKind) bool {
	return s.deps.Rates.take(sharedRate{kind: kind, server: s.deps.Server}, 1, s.deps.Now())
}
