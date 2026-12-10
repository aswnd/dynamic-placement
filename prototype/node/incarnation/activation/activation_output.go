package activation

import (
	"encoding/hex"
	"errors"
	"time"

	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/object_sdk/storage"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type execution struct {
	request  activationtypes.Request
	response activationtypes.Response
	batch    storage.ChangeBatch
	event    *eventlog.TimedEvent
	queuedAt time.Time
}

// runOutputWorker persists each execution result before releasing its response.
// A single worker preserves the order established by the input worker. Closing
// uploadQueue transfers graceful-completion ownership to the upload worker; it
// must not cancel serving before that worker has drained the queue.
func (o *Activation) runOutputWorker() {
	defer close(o.uploadQueue)

	for {
		if o.servingCtx.Err() != nil {
			return
		}
		if o.checkFenced() {
			return
		}

		select {
		case result, ok := <-o.outputQueue:
			if !ok {
				return
			}
			o.recordQueueWait("activation_output_queue_wait", result.request, result.queuedAt)
			if o.servingCtx.Err() != nil {
				result.event.End(errors.New("activation stopped before persistence"))
				return
			}
			if o.checkFenced() {
				result.event.End(errors.New("runtime fenced before persistence"))
				result.request.Response <- activationtypes.Response{Err: status.Error(codes.Unknown, "runtime was fenced after object execution")}
				return
			}

			// Keep persistence tied to activation shutdown, not caller cancellation.
			err := o.persistChanges(o.servingCtx, result.batch)
			if err != nil {
				result.event.End(err)
				result.request.Response <- activationtypes.Response{Err: runtimePersistenceError(err, true)}
				o.stopServing()
				return
			}
			if !result.batch.Noop {
				o.persistedThrough.Store(result.batch.Sequence)
			}
			o.hitFailpoint(failpoint.NormalAfterPersistence,
				"request_id", hex.EncodeToString(result.request.Request.GetRequestId()),
				"persistence_sequence", result.batch.Sequence,
				"state_changed", !result.batch.Noop,
			)
			result.event.End(result.response.Err,
				"persistence_sequence", result.batch.Sequence,
				"state_changed", !result.batch.Noop,
			)
			result.request.Response <- result.response
			if !result.batch.Noop {
				select {
				case o.uploadQueue <- result.batch:
				case <-o.servingCtx.Done():
					return
				case <-o.fenceCtx.Done():
					return
				}
			}
		case <-o.servingCtx.Done():
			return
		case <-o.fenceCtx.Done():
			return
		}
	}
}
