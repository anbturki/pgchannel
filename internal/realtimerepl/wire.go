package realtimerepl

import (
	"bytes"
	"encoding/binary"
	"errors"
	"time"
)

var errMessageShort = errors.New("realtimerepl: a replication message ends early")

// postgresEpoch is where the replication protocol's clocks count from: microseconds since
// 2000-01-01 00:00 UTC (PostgreSQL 18 docs, 54.4 Streaming Replication Protocol).
var postgresEpoch = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

func timeOf(micros int64) time.Time {
	return postgresEpoch.Add(time.Duration(micros) * time.Microsecond)
}

func microsOf(at time.Time) int64 { return at.Sub(postgresEpoch).Microseconds() }

// reader reads the protocol's big-endian fields from one message; the first short read
// sticks, so a caller checks err once at the end.
type reader struct {
	data []byte
	err  error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || len(r.data) < n {
		r.err = errMessageShort
		return nil
	}
	taken := r.data[:n]
	r.data = r.data[n:]
	return taken
}

func (r *reader) byte() byte {
	taken := r.take(1)
	if taken == nil {
		return 0
	}
	return taken[0]
}

func (r *reader) uint16() uint16 {
	taken := r.take(2)
	if taken == nil {
		return 0
	}
	return binary.BigEndian.Uint16(taken)
}

func (r *reader) uint32() uint32 {
	taken := r.take(4)
	if taken == nil {
		return 0
	}
	return binary.BigEndian.Uint32(taken)
}

func (r *reader) uint64() uint64 {
	taken := r.take(8)
	if taken == nil {
		return 0
	}
	return binary.BigEndian.Uint64(taken)
}

// string reads a NUL-terminated String field.
func (r *reader) string() string {
	if r.err != nil {
		return ""
	}
	end := bytes.IndexByte(r.data, 0)
	if end < 0 {
		r.err = errMessageShort
		return ""
	}
	value := string(r.data[:end])
	r.data = r.data[end+1:]
	return value
}
