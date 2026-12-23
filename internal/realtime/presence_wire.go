package realtime

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"time"
)

// presenceBody is a presence event's payload: its type,
// always presence, the operation and, for a track, the state to show.
type presenceBody struct {
	Type    Event             `json:"type"`
	Event   PresenceOperation `json:"event"`
	Payload json.RawMessage   `json:"payload"`
}

// presenceConfig is a join's config.presence: the
// socket's key, made by the server when absent or empty, and whether it receives presence.
type presenceConfig struct {
	Presence struct {
		Key     string `json:"key"`
		Enabled bool   `json:"enabled"`
	} `json:"presence"`
}

const codeTooManyPresenceEvents = "realtime_too_many_presence_events"

// presenceMetaRef names the server's id of one track inside its meta, Phoenix's phx_ref.
const presenceMetaRef = "phx_ref"

// meta is one tracked state as members see it: the payload's keys plus phx_ref.
type meta map[string]json.RawMessage

// presenceEntry is one key's state, the value of presence_state and of a diff's sides.
type presenceEntry struct {
	Metas []meta `json:"metas"`
}

type presenceEntries map[string]presenceEntry

type presenceDiff struct {
	Joins  presenceEntries `json:"joins"`
	Leaves presenceEntries `json:"leaves"`
}

func presenceConfigOf(config json.RawMessage) (presenceConfig, error) {
	var parsed presenceConfig
	if len(config) == 0 || string(config) == "null" {
		return parsed, nil
	}
	err := json.Unmarshal(config, &parsed)
	return parsed, err
}

// presenceRefusal refuses a join whose config.presence is not an object or names a key
// outside the presence key rule.
func presenceRefusal(config json.RawMessage) string {
	parsed, err := presenceConfigOf(config)
	if err != nil {
		return codeEventInvalid
	}
	key := parsed.Presence.Key
	if key != "" && !presenceKey(key) {
		return codeEventInvalid
	}
	return ""
}

// metaOf is a track's payload as its meta, or the refusal: a JSON object (absent is empty)
// within the server's byte and key caps.
func metaOf(payload json.RawMessage, limits Settings) (meta, string) {
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	var state meta
	if json.Unmarshal(payload, &state) != nil || state == nil {
		return nil, codeEventInvalid
	}
	isTooLarge := int64(len(payload)) > limits.MaxPresencePayloadBytes || int64(len(state)) > limits.MaxPresenceKeysPerObject
	if isTooLarge {
		return nil, codePayloadTooLarge
	}
	ref, _ := json.Marshal(rand.Text())
	state[presenceMetaRef] = ref
	return state, ""
}

// sameState: the payloads match but for phx_ref, so a track changes nothing.
func sameState(a, b meta) bool {
	if len(a) != len(b) {
		return false
	}
	for name, value := range a {
		isRef := name == presenceMetaRef
		if !isRef && !bytes.Equal(value, b[name]) {
			return false
		}
	}
	return true
}

func entriesOf(key string, state meta) presenceEntries {
	return presenceEntries{key: {Metas: []meta{state}}}
}

func presenceFrame(event Event, body any) Frame {
	payload, _ := json.Marshal(body)
	return Frame{Event: event, Payload: payload}
}

// callWindow counts one socket's presence calls in a fixed window: the first call after the window ends opens the next.
type callWindow struct {
	count   int64
	resetAt time.Time
}

func (w *callWindow) take(now time.Time, limits Settings) bool {
	if w.resetAt.IsZero() || now.After(w.resetAt) {
		w.count = 0
		w.resetAt = now.Add(limits.PresenceCallWindow)
	}
	if w.count >= limits.MaxPresenceCallsPerWindow {
		return false
	}
	w.count++
	return true
}
