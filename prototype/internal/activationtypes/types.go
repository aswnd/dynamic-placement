package activationtypes

import (
	"context"
	"time"

	nodev1 "prototype/api/node/v1"
)

type Key struct {
	Kind string
	ID   uint64
}

type Request struct {
	Context     context.Context
	Request     *nodev1.InternalInvokeRequest
	Response    chan<- Response
	EnqueueTime time.Time
}

type Response struct {
	Response *nodev1.InternalInvokeResponse
	Err      error
}
