package activation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/eventlog"
	"prototype/internal/object_sdk/storage"
	"prototype/internal/retry"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	uploadBatchSize      = 1024
	uploadBatchByteLimit = 16 << 20
	uploadBatchDelay     = 5 * time.Second
	uploadInitialBackoff = 100 * time.Millisecond
	uploadMaximumBackoff = 2 * time.Second
)

type frameBatch struct {
	ObjectKind  string                `json:"object_kind"`
	ObjectID    uint64                `json:"object_id"`
	ObjectEpoch uint64                `json:"object_epoch"`
	First       uint64                `json:"first_sequence"`
	Last        uint64                `json:"last_sequence"`
	Frames      []storage.ChangeBatch `json:"frames"`
}

type relocationFrameSink interface {
	Publish(storage.ChangeBatch)
}

type uploadControl struct {
	attach relocationFrameSink
	reply  chan uploadControlResult
}

type uploadControlResult struct {
	garageThrough uint64
}

func (o *Activation) runUploadWorker(batchDelay time.Duration) bool {
	defer close(o.uploadWorkerDone)
	if !o.uploadBacklogUntilDone(o.servingCtx) {
		return false
	}
	var pending *storage.ChangeBatch
	for {
		var first storage.ChangeBatch
		if pending != nil {
			first = *pending
			pending = nil
		} else {
			select {
			case control := <-o.uploadControl:
				o.applyUploadControl(control)
				continue
			case batch, ok := <-o.uploadQueue:
				if !ok {
					return true
				}
				first = batch
			case <-o.servingCtx.Done():
				return false
			}
		}
		// Stream persisted changes immediately; Garage still uses the batch below.
		// Attachment is serialized on this worker, so anything published before
		// attachment is included in the durable garageThrough baseline instead.
		o.publishRelocationBatch(first)
		batches := []storage.ChangeBatch{first}
		batchBytes := encodedChangeBatchSize(first)
		var pendingControl *uploadControl
		timer := time.NewTimer(batchDelay)
	collect:
		for len(batches) < uploadBatchSize {
			select {
			case batch, ok := <-o.uploadQueue:
				if !ok {
					timer.Stop()
					// Graceful completion must not wait for the batching delay.
					// Flush the final partial batch as soon as the producer closes.
					return o.uploadFinalBatchUntilDone(o.servingCtx, batches)
				}
				size := encodedChangeBatchSize(batch)
				if batchBytes+size > uploadBatchByteLimit {
					pending = &batch
					break collect
				}
				o.publishRelocationBatch(batch)
				batches = append(batches, batch)
				batchBytes += size
			case control := <-o.uploadControl:
				pendingControl = &control
				break collect
			case <-timer.C:
				break collect
			case <-o.servingCtx.Done():
				timer.Stop()
				return false
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if !o.uploadUntilDone(o.servingCtx, batches) {
			return false
		}
		if pendingControl != nil {
			o.applyUploadControl(*pendingControl)
		}
		if o.servingCtx.Err() != nil {
			return false
		}
	}
}

func (o *Activation) uploadFinalBatchUntilDone(ctx context.Context, batches []storage.ChangeBatch) bool {
	operationID := o.currentRelocationOperationID()
	if operationID == "" {
		return o.uploadUntilDone(ctx, batches)
	}
	encodedBytes := 0
	for _, batch := range batches {
		encodedBytes += encodedChangeBatchSize(batch)
	}
	upload := eventlog.StartTimed("activation_drain",
		"operation_id", operationID,
		"object_kind", o.key.Kind,
		"object_id", o.key.ID,
		"object_epoch", o.placement.GetObjectEpoch(),
		"stage", "final_upload",
		"frame_count", len(batches),
		"first_sequence", batches[0].Sequence,
		"last_sequence", batches[len(batches)-1].Sequence,
		"encoded_bytes", encodedBytes,
	)
	drained := o.uploadUntilDone(ctx, batches)
	if drained {
		upload.End(nil, "garage_through", o.garageThrough)
	} else {
		err := ctx.Err()
		if err == nil {
			err = fmt.Errorf("final Garage upload did not drain")
		}
		upload.End(err, "garage_through", o.garageThrough)
	}
	return drained
}

func (o *Activation) applyUploadControl(control uploadControl) {
	if control.attach != nil {
		o.uploadRelocationMu.Lock()
		o.uploadRelocation = control.attach
		o.uploadRelocationMu.Unlock()
	}
	control.reply <- uploadControlResult{garageThrough: o.garageThrough}
}

func encodedChangeBatchSize(batch storage.ChangeBatch) int {
	encoded, err := json.Marshal(batch)
	if err != nil {
		return uploadBatchByteLimit
	}
	return len(encoded)
}

func (o *Activation) publishRelocationBatches(batches []storage.ChangeBatch) {
	for _, batch := range batches {
		o.publishRelocationBatch(batch)
	}
}

func (o *Activation) publishRelocationBatch(batch storage.ChangeBatch) {
	o.uploadRelocationMu.Lock()
	relocation := o.uploadRelocation
	o.uploadRelocationMu.Unlock()
	if relocation == nil {
		return
	}
	relocation.Publish(batch)
}

func (o *Activation) uploadBacklogUntilDone(ctx context.Context) bool {
	err := retry.Do(ctx, retry.Backoff{
		Initial: uploadInitialBackoff,
		Maximum: uploadMaximumBackoff,
	}, func(error) bool {
		return true
	}, func() error {
		batches := o.uploadBacklog
		for len(batches) > 0 {
			count := uploadBatchPrefix(batches)
			if _, err := o.uploadFrameBatch(ctx, o.placement,
				o.placement.GetObjectEpoch(), batches[:count]); err != nil {
				log.Printf("upload frame backlog %s/%d epoch %d: %v", o.key.Kind, o.key.ID,
					o.placement.GetObjectEpoch(), err)
				return err
			}
			o.garageThrough = batches[count-1].Sequence
			batches = batches[count:]
		}
		return nil
	})
	return err == nil
}

func uploadBatchPrefix(batches []storage.ChangeBatch) int {
	bytes := 0
	for count, batch := range batches[:min(len(batches), uploadBatchSize)] {
		size := encodedChangeBatchSize(batch)
		if count > 0 && bytes+size > uploadBatchByteLimit {
			return count
		}
		bytes += size
	}
	return min(len(batches), uploadBatchSize)
}

func (o *Activation) uploadUntilDone(ctx context.Context, batches []storage.ChangeBatch) bool {
	operationID := o.currentRelocationOperationID()
	var upload *eventlog.TimedEvent
	if operationID != "" {
		encodedBytes := 0
		for _, batch := range batches {
			encodedBytes += encodedChangeBatchSize(batch)
		}
		upload = eventlog.StartTimed("activation_upload",
			"operation_id", operationID,
			"object_kind", o.key.Kind,
			"object_id", o.key.ID,
			"object_epoch", o.placement.GetObjectEpoch(),
			"stage", "garage_batch",
			"frame_count", len(batches),
			"first_sequence", batches[0].Sequence,
			"last_sequence", batches[len(batches)-1].Sequence,
			"encoded_bytes", encodedBytes,
			"admission_closed_at_start", o.admissionCtx.Err() != nil,
		)
	}
	durabilityUpload := eventlog.StartTimed("durability_upload",
		"object_kind", o.key.Kind,
		"object_id", o.key.ID,
		"object_epoch", o.placement.GetObjectEpoch(),
		"stage", "garage_batch",
		"frame_count", len(batches),
		"first_sequence", batches[0].Sequence,
		"last_sequence", batches[len(batches)-1].Sequence,
	)
	attempts := 0
	encodedBytes := 0
	err := retry.Do(ctx, retry.Backoff{
		Initial: uploadInitialBackoff,
		Maximum: uploadMaximumBackoff,
	}, func(error) bool {
		return true
	}, func() error {
		attempts++
		bytes, err := o.uploadFrameBatch(ctx, o.placement, o.placement.GetObjectEpoch(), batches)
		if bytes != 0 {
			encodedBytes = bytes
		}
		if err == nil {
			o.garageThrough = batches[len(batches)-1].Sequence
			return nil
		} else {
			log.Printf("upload frames %s/%d epoch %d sequences %d-%d: %v", o.key.Kind, o.key.ID,
				o.placement.GetObjectEpoch(), batches[0].Sequence, batches[len(batches)-1].Sequence, err)
			return err
		}
	})
	durabilityUpload.End(err,
		"encoded_bytes", encodedBytes,
		"attempts", attempts,
		"garage_through", o.garageThrough,
	)
	if upload != nil {
		upload.End(err,
			"attempts", attempts,
			"garage_through", o.garageThrough,
			"admission_closed_at_end", o.admissionCtx.Err() != nil,
		)
	}
	return err == nil
}

// uploadFrameBatch writes only to Garage. PostgreSQL remains an independent
// staging log; duplicate or overlapping immutable batches are resolved by
// sequence during recovery.
func (o *Activation) uploadFrameBatch(
	ctx context.Context,
	placement *nodev1.Placement,
	objectEpoch uint64,
	batches []storage.ChangeBatch,
) (int, error) {
	if len(batches) == 0 {
		return 0, nil
	}
	payload := frameBatch{
		ObjectKind: placement.GetObjectKind(), ObjectID: placement.GetObjectId(),
		ObjectEpoch: objectEpoch,
		First:       batches[0].Sequence, Last: batches[len(batches)-1].Sequence, Frames: batches,
	}
	if payload.First == 0 {
		return 0, fmt.Errorf("frame batch starts at sequence zero")
	}
	for i, batch := range batches {
		if batch.Noop || batch.Sequence != payload.First+uint64(i) {
			return 0, fmt.Errorf("frame batch is not contiguous")
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("encode frame batch: %w", err)
	}
	digest := sha256.Sum256(encoded)
	key := fmt.Sprintf("frames/%s/%d/%d/%020d-%020d-%s.json", url.PathEscape(payload.ObjectKind),
		payload.ObjectID, payload.ObjectEpoch, payload.First, payload.Last, hex.EncodeToString(digest[:]))
	if _, err := o.objectStore.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(o.objectStoreBucket), Key: aws.String(key),
		Body: bytes.NewReader(encoded), ContentType: aws.String("application/json"),
	}); err != nil {
		return len(encoded), fmt.Errorf("put frame batch: %w", err)
	}
	return len(encoded), nil
}
