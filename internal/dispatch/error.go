package dispatch

import "errors"

// ErrClosed indicates that the scheduler has been closed.
var ErrClosed = errors.New("scheduler is closed")
