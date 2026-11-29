// Package apperr carries the cross-layer permanence contract: errors that
// retrying can never fix (malformed payload, schema rejection) so callers
// dead-letter instead of retrying forever. One type — processor, the
// ClickHouse writer and the archive dead-letterer used to carry three
// divergent copies (and the archive's duck-typing probe matched none of the
// real ones, so permanent CH rejections were retried forever).
package apperr

import "errors"

// PermanentError marks an error that can NEVER succeed on retry.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent classifies err as unretryable.
func Permanent(err error) error { return &PermanentError{Err: err} }

// IsPermanent reports whether err (or its chain) is a PermanentError.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}
