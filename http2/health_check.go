package http2

import (
	"errors"
	"time"
)

const lostPingMessage = "http2: client connection lost"

// PingAckTimeoutError is returned to streams interrupted by a health check
// whose PING was flushed but not acknowledged before its deadline.
//
// Like StreamError and GoAwayError, it is returned by value, so errors.As
// needs a PingAckTimeoutError variable to fill in:
//
//	var timeout PingAckTimeoutError
//	if errors.As(err, &timeout) { ... }
//
// It deliberately has no Timeout method. The request itself did not time out,
// so callers checking url.Error.Timeout or os.IsTimeout keep treating it as a
// lost connection.
type PingAckTimeoutError struct {
	// Deadline belongs to the connection's PING, not to any individual request.
	Deadline time.Time
	// AckWait is the time spent waiting for the ACK after the PING was flushed.
	// The deadline also covers acquiring the write lock and writing the PING,
	// so AckWait can be much shorter than Transport.PingTimeout.
	AckWait time.Duration
}

func (PingAckTimeoutError) Error() string { return lostPingMessage }

// HealthCheckFailureDetails describes a failed health-check PING. Timings are
// retrospective and do not impose deadlines on the write lock or socket writes.
// Stream counts are snapshots, not a count of requests interrupted by the check.
type HealthCheckFailureDetails struct {
	// Phase is prepare, write_frame, flush, or ack_wait at the point of failure.
	Phase string
	// WriteLockWait is time spent acquiring the connection's write mutex.
	WriteLockWait time.Duration
	// WriteDuration includes writing the PING frame and flushing the TLS stream.
	WriteDuration time.Duration
	// AckWait is time spent waiting after a successful flush.
	AckWait time.Duration
	// TotalDuration includes all PING phases.
	TotalDuration time.Duration
	// PingWriteCompleted reports whether the PING flush succeeded.
	PingWriteCompleted bool
	// DeadlineExpiredBeforeAckWait distinguishes a deadline consumed before
	// waiting for the ACK from one that expires during the wait.
	DeadlineExpiredBeforeAckWait bool
	// AckTimeoutAt is the PING deadline if it expired while waiting for the
	// ACK, or zero for other failures, including a timeout on the reader.
	AckTimeoutAt time.Time
	// ActiveStreamsAtStart is sampled before attempting the PING.
	ActiveStreamsAtStart int
	// ActiveStreamsAtFailure is sampled before closing the failed connection.
	ActiveStreamsAtFailure int
}

// A deadline can win the select in ping even when the ACK or a read failure
// is ready. Keep the caller's deadline error, but don't attribute those ties
// to an unanswered PING.
func (d *HealthCheckFailureDetails) noteAckDeadline(deadline time.Time, ack, readerDone <-chan struct{}) {
	if d.DeadlineExpiredBeforeAckWait {
		return
	}
	select {
	case <-ack:
	case <-readerDone:
	default:
		d.AckTimeoutAt = deadline
	}
}

func (d *HealthCheckFailureDetails) streamError() error {
	if !d.AckTimeoutAt.IsZero() {
		return PingAckTimeoutError{Deadline: d.AckTimeoutAt, AckWait: d.AckWait}
	}
	return errors.New(lostPingMessage)
}
