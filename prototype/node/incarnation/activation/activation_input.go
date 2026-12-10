package activation

import (
	"encoding/hex"
	"errors"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/failpoint"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// runInputWorker executes requests serially and forwards their results to the
// output worker. It never releases a response directly to the caller.
func (o *Activation) runInputWorker() {
	// This worker is the only outputQueue producer. Closing it on exit lets the
	// output worker persist every result already handed off before it exits.
	defer close(o.outputQueue)
	defer o.stopAdmission()

	for {
		if o.servingCtx.Err() != nil {
			return
		}
		// A select may choose a buffered request even when fencing is also
		// ready. Check first so shutdown does not execute more queued work.
		if o.checkFenced() {
			o.stopServing()
			return
		}

		select {
		case request, ok := <-o.inputQueue:
			if !ok {
				return
			}
			o.recordQueueWait("activation_enqueue_wait", request, request.EnqueueTime)
			if o.servingCtx.Err() != nil {
				return
			}
			if o.checkFenced() {
				request.Response <- activationtypes.Response{Err: status.Error(codes.Aborted, "runtime was fenced before object execution")}
				o.stopServing()
				return
			}
			if request.Context.Err() != nil {
				continue
			}

			executionEvent := o.startExecutionEvent(request)
			payload, handleErr, panicked := o.executeRequest(request)
			if panicked {
				executionEvent.End(errors.New("object handler panicked"))
				request.Response <- activationtypes.Response{Err: status.Error(codes.Unknown, "object handler failed")}
				o.stopServing()
				return
			}
			// A handler may resume after lease expiry before the renewal worker.
			// Discard its result and private mutations before they enter persistence.
			if o.checkFenced() {
				executionEvent.End(errors.New("runtime fenced after object handler"))
				request.Response <- activationtypes.Response{Err: status.Error(codes.Unknown, "runtime was fenced after object execution")}
				o.stopServing()
				return
			}
			batch := o.storage.GetChangesAndReset()
			o.hitFailpoint(failpoint.NormalAfterExecution,
				"request_id", hex.EncodeToString(request.Request.GetRequestId()),
				"persistence_sequence", batch.Sequence,
				"state_changed", !batch.Noop,
			)

			response := activationtypes.Response{Err: objectHandlerError(handleErr)}
			if handleErr == nil {
				response.Response = &nodev1.InternalInvokeResponse{Payload: payload}
			}

			if o.servingCtx.Err() != nil {
				executionEvent.End(errors.New("activation stopped after object handler"))
				return
			}
			result := execution{
				request: request, response: response, batch: batch,
				event:    executionEvent,
				queuedAt: time.Now(),
			}
			select {
			case o.outputQueue <- result:
			case <-o.servingCtx.Done():
				executionEvent.End(errors.New("activation stopped after object handler"))
				return
			case <-o.fenceCtx.Done():
				executionEvent.End(errors.New("runtime fenced after object handler"))
				request.Response <- activationtypes.Response{Err: status.Error(codes.Unknown, "runtime was fenced after object execution")}
				o.stopServing()
				return
			}
		case <-o.servingCtx.Done():
			return
		case <-o.fenceCtx.Done():
			o.stopServing()
			return
		}
	}
}

func (o *Activation) executeRequest(request activationtypes.Request) (payload []byte, handleErr error, panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()

	payload, handleErr = o.object.Handle(
		o.servingCtx,
		o.storage,
		request.Request.GetMethod(),
		request.Request.GetPayload(),
	)
	return payload, handleErr, false
}

func objectHandlerError(err error) error {
	if err == nil {
		return nil
	}
	// Object code owns its status code and message, but not runtime routing
	// actions. ABORTED and FAILED_PRECONDITION are reserved for routing, so an
	// object cannot invalidate placement or authorize a retry after executing.
	s := status.Convert(err)
	if s.Code() == codes.Aborted || s.Code() == codes.FailedPrecondition {
		return status.Error(codes.Unknown, s.Message())
	}
	return status.Error(s.Code(), s.Message())
}
