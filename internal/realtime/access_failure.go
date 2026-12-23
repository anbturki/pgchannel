package realtime

import "errors"

// AccessFailureClass is what kind of failure kept a policy check from answering.
type AccessFailureClass string

const (
	AccessFailureTimeout AccessFailureClass = "timeout"
	AccessFailureTLS     AccessFailureClass = "tls"
	AccessFailureConnect AccessFailureClass = "connect"
	AccessFailureSQL     AccessFailureClass = "sql"
	AccessFailureOther   AccessFailureClass = "other"
)

// AccessFailure is a policy check that could not answer, by class and, for SQL, its
// SQLSTATE: what a log may name. The wrapped error's text may name a host or a login, so
// it is never logged or sent.
type AccessFailure struct {
	Class    AccessFailureClass
	SQLState string
	Err      error
}

func (f *AccessFailure) Error() string {
	return "realtime: the policy check failed: " + string(f.Class)
}

func (f *AccessFailure) Unwrap() error { return f.Err }

// FailureOf is what a log may name of err: its class and SQLSTATE, other for an error no
// check classed.
func FailureOf(err error) *AccessFailure {
	var failure *AccessFailure
	if errors.As(err, &failure) {
		return failure
	}
	return &AccessFailure{Class: AccessFailureOther}
}
