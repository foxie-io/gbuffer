package gbuffer

import "errors"

var (
	ErrClosed        = errors.New("gbuffer: closed")
	ErrFull          = errors.New("gbuffer: full")
	ErrDropped       = errors.New("gbuffer: dropped")
	ErrRejected      = errors.New("gbuffer: rejected")
	ErrInvalidConfig = errors.New("gbuffer: invalid config")
)
