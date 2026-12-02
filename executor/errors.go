package executor

import "errors"

type Error struct {
	Permanent bool
	Err       error
}

func (e *Error) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Permanent marks err as a permanent executor failure.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &Error{Permanent: true, Err: err}
}

// Retryable marks err as a retryable executor failure.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return &Error{Permanent: false, Err: err}
}

// IsPermanent reports whether err is explicitly marked as permanent.
func IsPermanent(err error) bool {
	var classified *Error
	return errors.As(err, &classified) && classified.Permanent
}

// IsRetryable reports whether err is not explicitly marked as permanent.
func IsRetryable(err error) bool {
	return err != nil && !IsPermanent(err)
}
