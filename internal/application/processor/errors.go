package processor

import (
	"github.com/example/alert-platform/internal/domain/apperr"
)

// PermanentError marks an event that can NEVER succeed on retry (malformed
// payload, contract violation). The transport quarantines such messages into
// the DLQ and commits the offset — a poison message must not wedge the
// consumer group (docs/04 §1 alert.dlq.v1).
//
// Transient errors (dependency outage) are NOT wrapped: they fail the
// consumer so the offset stays uncommitted and at-least-once redelivery
// handles recovery.
//
// The type itself lives in domain/apperr — shared with the ClickHouse writer
// and the archive dead-letterer so classification stays consistent end to end.
type PermanentError = apperr.PermanentError

// Permanent classifies an error as unretryable.
func Permanent(err error) error { return apperr.Permanent(err) }

// IsPermanent reports whether err (or its chain) is a PermanentError.
func IsPermanent(err error) bool { return apperr.IsPermanent(err) }
