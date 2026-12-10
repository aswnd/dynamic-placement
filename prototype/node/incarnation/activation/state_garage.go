package activation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"prototype/internal/object_sdk/storage"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/sync/errgroup"
)

const (
	garageDownloadConcurrency = 32
	checkpointFrameThreshold  = 10_000
	checkpointScanInterval    = 30 * time.Second
)

type stateCheckpoint struct {
	ObjectKind  string            `json:"object_kind"`
	ObjectID    uint64            `json:"object_id"`
	ObjectEpoch uint64            `json:"object_epoch"`
	Sequence    uint64            `json:"sequence"`
	Values      map[string][]byte `json:"values"`
}

type garageLog struct {
	checkpoint      recoveredState
	frames          map[uint64]map[uint64]map[string]storage.Change
	checkpointBytes int
	frameBytes      int
}

func (o *Activation) readGarageLog(
	ctx context.Context,
	objectKind string,
	objectID uint64,
) (garageLog, error) {
	return o.readGarageLogFrom(ctx, objectKind, objectID, nil)
}

func (o *Activation) readGarageLogFrom(
	ctx context.Context,
	objectKind string,
	objectID uint64,
	checkpoint *recoveredState,
) (garageLog, error) {
	var baseline recoveredState
	var checkpointBytes int
	if checkpoint != nil {
		if checkpoint.ObjectEpoch == 0 || checkpoint.Values == nil {
			return garageLog{}, fmt.Errorf("cached checkpoint has no object boundary")
		}
		baseline = recoveredState{
			ObjectEpoch: checkpoint.ObjectEpoch,
			Sequence:    checkpoint.Sequence,
			Values:      cloneValues(checkpoint.Values),
		}
	} else {
		var err error
		baseline, checkpointBytes, err = o.readLatestGarageCheckpoint(ctx, objectKind, objectID)
		if err != nil {
			return garageLog{}, err
		}
	}

	framePrefix := fmt.Sprintf("frames/%s/%d/", url.PathEscape(objectKind), objectID)
	frameKeys, err := o.listObjectKeys(ctx, framePrefix)
	if err != nil {
		return garageLog{}, fmt.Errorf("list frame batches: %w", err)
	}
	result, err := o.readGarageFrames(ctx, objectKind, objectID, baseline, frameKeys)
	result.checkpointBytes = checkpointBytes
	return result, err
}

func (o *Activation) readLatestGarageCheckpoint(
	ctx context.Context,
	objectKind string,
	objectID uint64,
) (recoveredState, int, error) {
	prefix := fmt.Sprintf("checkpoints/%s/%d/", url.PathEscape(objectKind), objectID)
	keys, err := o.listObjectKeys(ctx, prefix)
	if err != nil {
		return recoveredState{}, 0, fmt.Errorf("list checkpoints: %w", err)
	}
	keys, err = latestCheckpointKeys(keys)
	if err != nil {
		return recoveredState{}, 0, err
	}
	objects, err := o.getObjects(ctx, keys)
	if err != nil {
		return recoveredState{}, 0, fmt.Errorf("get checkpoints: %w", err)
	}
	result := recoveredState{ObjectEpoch: 1, Values: map[string][]byte{}}
	found := false
	for index, key := range keys {
		var stored stateCheckpoint
		if err := json.Unmarshal(objects[index], &stored); err != nil {
			return recoveredState{}, 0, fmt.Errorf("decode checkpoint %q: %w", key, err)
		}
		keyEpoch, keySequence, err := checkpointKeyBoundary(key)
		if err != nil {
			return recoveredState{}, 0, err
		}
		if stored.ObjectKind != objectKind || stored.ObjectID != objectID ||
			stored.ObjectEpoch != keyEpoch || stored.Sequence != keySequence || stored.Values == nil {
			return recoveredState{}, 0, fmt.Errorf("checkpoint %q describes another object", key)
		}
		switch {
		case !found || boundaryAfter(stored.ObjectEpoch, stored.Sequence, result.ObjectEpoch, result.Sequence):
			result.ObjectEpoch = stored.ObjectEpoch
			result.Sequence = stored.Sequence
			result.Values = stored.Values
			found = true
		case stored.ObjectEpoch == result.ObjectEpoch && stored.Sequence == result.Sequence:
			equal, err := equalValues(result.Values, stored.Values)
			if err != nil {
				return recoveredState{}, 0, err
			}
			if !equal {
				return recoveredState{}, 0, fmt.Errorf("checkpoints at sequence %d contain different state", stored.Sequence)
			}
		}
	}
	return result, encodedObjectsBytes(objects), nil
}

func (o *Activation) readGarageFrames(
	ctx context.Context,
	objectKind string,
	objectID uint64,
	checkpoint recoveredState,
	frameKeys []string,
) (garageLog, error) {
	result := garageLog{
		checkpoint: recoveredState{
			ObjectEpoch: checkpoint.ObjectEpoch,
			Sequence:    checkpoint.Sequence,
			Values:      cloneValues(checkpoint.Values),
		},
		frames: make(map[uint64]map[uint64]map[string]storage.Change),
	}
	frameKeys = framesAfterCheckpoint(frameKeys, checkpoint.ObjectEpoch, checkpoint.Sequence)
	frameObjects, err := o.getObjects(ctx, frameKeys)
	if err != nil {
		return garageLog{}, fmt.Errorf("get frame batches: %w", err)
	}
	result.frameBytes = encodedObjectsBytes(frameObjects)
	for index, key := range frameKeys {
		var batch frameBatch
		if err := json.Unmarshal(frameObjects[index], &batch); err != nil {
			return garageLog{}, fmt.Errorf("decode frame batch %q: %w", key, err)
		}
		if batch.ObjectKind != objectKind || batch.ObjectID != objectID || batch.ObjectEpoch == 0 ||
			batch.First == 0 || batch.Last < batch.First || uint64(len(batch.Frames)) != batch.Last-batch.First+1 {
			return garageLog{}, fmt.Errorf("frame batch %q is invalid", key)
		}
		epochFrames := result.frames[batch.ObjectEpoch]
		if epochFrames == nil {
			epochFrames = make(map[uint64]map[string]storage.Change)
			result.frames[batch.ObjectEpoch] = epochFrames
		}
		for index, frame := range batch.Frames {
			if frame.Noop || frame.Sequence != batch.First+uint64(index) {
				return garageLog{}, fmt.Errorf("frame batch %q is not contiguous", key)
			}
			if err := mergeFrame(epochFrames, frame); err != nil {
				return garageLog{}, fmt.Errorf("frame batch %q: %w", key, err)
			}
		}
	}
	return result, nil
}

func (o *Activation) runCheckpointWorker(ctx context.Context, interval time.Duration) {
	for {
		if err := o.compactGarageCheckpoint(ctx, checkpointFrameThreshold); err != nil && ctx.Err() == nil {
			log.Printf("compact Garage checkpoint %s/%d epoch %d: %v", o.key.Kind, o.key.ID,
				o.placement.GetObjectEpoch(), err)
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		}
	}
}

func (o *Activation) compactGarageCheckpoint(ctx context.Context, frameThreshold uint64) error {
	objectKind := o.placement.GetObjectKind()
	objectID := o.placement.GetObjectId()
	objectEpoch := o.placement.GetObjectEpoch()
	checkpoint, _, err := o.readLatestGarageCheckpoint(ctx, objectKind, objectID)
	if err != nil {
		return err
	}
	framePrefix := fmt.Sprintf("frames/%s/%d/", url.PathEscape(objectKind), objectID)
	frameKeys, err := o.listObjectKeys(ctx, framePrefix)
	if err != nil {
		return fmt.Errorf("list frame batches: %w", err)
	}
	log, err := o.readGarageFrames(ctx, objectKind, objectID, checkpoint, frameKeys)
	if err != nil {
		return err
	}
	garageThrough := contiguousEpochHead(log.frames[objectEpoch], checkpointForEpoch(checkpoint, objectEpoch))
	materialized, applied, err := materializeGarageLog(log, objectEpoch, garageThrough, nil)
	if err != nil {
		return err
	}
	if applied < frameThreshold {
		return nil
	}
	if err := o.uploadCheckpoint(ctx, objectKind, objectID, materialized.ObjectEpoch,
		materialized.Sequence, materialized.Values); err != nil {
		return err
	}
	if o.checkpoints != nil {
		o.checkpoints.Put(objectKind, objectID, materialized.ObjectEpoch, materialized.Sequence, materialized.Values)
	}
	return nil
}

func boundaryAfter(epoch, sequence, otherEpoch, otherSequence uint64) bool {
	return epoch > otherEpoch || epoch == otherEpoch && sequence > otherSequence
}

func latestCheckpointKeys(keys []string) ([]string, error) {
	var latestEpoch, latestSequence uint64
	result := make([]string, 0, 1)
	for _, key := range keys {
		epoch, sequence, err := checkpointKeyBoundary(key)
		if err != nil {
			return nil, err
		}
		switch {
		case len(result) == 0 || boundaryAfter(epoch, sequence, latestEpoch, latestSequence):
			latestEpoch, latestSequence = epoch, sequence
			result = append(result[:0], key)
		case epoch == latestEpoch && sequence == latestSequence:
			result = append(result, key)
		}
	}
	return result, nil
}

func checkpointKeyBoundary(key string) (uint64, uint64, error) {
	components := strings.Split(strings.Trim(key, "/"), "/")
	name := path.Base(key)
	var epochText, sequenceText string
	switch len(components) {
	case 4:
		parts := strings.SplitN(name, "-", 3)
		if len(parts) != 3 {
			return 0, 0, fmt.Errorf("checkpoint object key %q is invalid", key)
		}
		epochText, sequenceText = parts[0], parts[1]
	case 5:
		// Checkpoints written before they became object-scoped used
		// checkpoints/<kind>/<id>/<epoch>/<sequence>-<hash>.json.
		parts := strings.SplitN(name, "-", 2)
		if len(parts) != 2 {
			return 0, 0, fmt.Errorf("checkpoint object key %q is invalid", key)
		}
		epochText, sequenceText = components[len(components)-2], parts[0]
	default:
		return 0, 0, fmt.Errorf("checkpoint object key %q is invalid", key)
	}
	epoch, err := strconv.ParseUint(epochText, 10, 64)
	if err != nil || epoch == 0 {
		return 0, 0, fmt.Errorf("checkpoint object key %q has an invalid epoch", key)
	}
	sequence, err := strconv.ParseUint(sequenceText, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("checkpoint object key %q has an invalid sequence", key)
	}
	return epoch, sequence, nil
}

func framesAfterCheckpoint(keys []string, checkpointEpoch, checkpointSequence uint64) []string {
	result := make([]string, 0, len(keys))
	for _, key := range keys {
		epoch, err := frameKeyEpoch(key)
		if err != nil || epoch > checkpointEpoch {
			result = append(result, key)
			continue
		}
		if epoch < checkpointEpoch {
			continue
		}
		parts := strings.SplitN(path.Base(key), "-", 3)
		if len(parts) != 3 {
			result = append(result, key)
			continue
		}
		last, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil || last > checkpointSequence {
			result = append(result, key)
		}
	}
	return result
}

func frameKeyEpoch(key string) (uint64, error) {
	directory := path.Base(path.Dir(key))
	epoch, err := strconv.ParseUint(directory, 10, 64)
	if err != nil || epoch == 0 {
		return 0, fmt.Errorf("frame object key %q has an invalid epoch", key)
	}
	return epoch, nil
}

func (o *Activation) listObjectKeys(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	var continuationToken *string
	for {
		response, err := o.objectStore.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(o.objectStoreBucket), Prefix: aws.String(prefix),
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return nil, err
		}
		for _, object := range response.Contents {
			if object.Key == nil || *object.Key == "" {
				return nil, fmt.Errorf("object listing contains an empty key")
			}
			keys = append(keys, *object.Key)
		}
		if !aws.ToBool(response.IsTruncated) {
			return keys, nil
		}
		if response.NextContinuationToken == nil || *response.NextContinuationToken == "" {
			return nil, fmt.Errorf("truncated object listing has no continuation token")
		}
		continuationToken = response.NextContinuationToken
	}
}

func (o *Activation) getObject(ctx context.Context, key string) ([]byte, error) {
	response, err := o.objectStore.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(o.objectStoreBucket), Key: aws.String(key),
	})
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	return io.ReadAll(response.Body)
}

func (o *Activation) getObjects(ctx context.Context, keys []string) ([][]byte, error) {
	objects := make([][]byte, len(keys))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(garageDownloadConcurrency)
	for index, key := range keys {
		group.Go(func() error {
			encoded, err := o.getObject(groupCtx, key)
			if err != nil {
				return fmt.Errorf("get object %q: %w", key, err)
			}
			objects[index] = encoded
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return objects, nil
}

func encodedObjectsBytes(objects [][]byte) int {
	var total int
	for _, object := range objects {
		total += len(object)
	}
	return total
}

func (o *Activation) uploadCheckpoint(
	ctx context.Context,
	objectKind string,
	objectID, objectEpoch, sequence uint64,
	values map[string][]byte,
) error {
	payload := stateCheckpoint{
		ObjectKind: objectKind, ObjectID: objectID, ObjectEpoch: objectEpoch,
		Sequence: sequence, Values: values,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode checkpoint: %w", err)
	}
	digest := sha256.Sum256(encoded)
	key := fmt.Sprintf("checkpoints/%s/%d/%020d-%020d-%s.json", url.PathEscape(objectKind), objectID,
		objectEpoch, sequence, hex.EncodeToString(digest[:]))
	if _, err := o.objectStore.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(o.objectStoreBucket), Key: aws.String(key),
		Body: bytes.NewReader(encoded), ContentType: aws.String("application/json"),
	}); err != nil {
		return fmt.Errorf("put checkpoint: %w", err)
	}
	return nil
}

func materializeEpoch(
	checkpoint recoveredState,
	garageFrames map[uint64]map[string]storage.Change,
	postgresFrames []storage.ChangeBatch,
	lastSequence uint64,
) (recoveredState, error) {
	if checkpoint.Sequence > lastSequence {
		return recoveredState{}, fmt.Errorf("checkpoint sequence %d exceeds epoch head %d", checkpoint.Sequence, lastSequence)
	}
	frames := make(map[uint64]map[string]storage.Change, len(garageFrames)+len(postgresFrames))
	for sequence, changes := range garageFrames {
		frames[sequence] = changes
	}
	for _, frame := range postgresFrames {
		if frame.Noop || frame.Sequence == 0 {
			return recoveredState{}, fmt.Errorf("PostgreSQL contains an invalid frame")
		}
		if err := mergeFrame(frames, frame); err != nil {
			return recoveredState{}, err
		}
	}
	values := cloneValues(checkpoint.Values)
	for sequence := checkpoint.Sequence + 1; sequence <= lastSequence; sequence++ {
		changes, ok := frames[sequence]
		if !ok {
			return recoveredState{}, fmt.Errorf("frame log is not contiguous at sequence %d", sequence)
		}
		if err := applyChanges(values, sequence, changes); err != nil {
			return recoveredState{}, err
		}
	}
	return recoveredState{ObjectEpoch: checkpoint.ObjectEpoch, Sequence: lastSequence, Values: values}, nil
}

func materializeGarageLog(
	log garageLog,
	throughEpoch, throughSequence uint64,
	postgresFrames []storage.ChangeBatch,
) (recoveredState, uint64, error) {
	if throughEpoch < log.checkpoint.ObjectEpoch ||
		throughEpoch == log.checkpoint.ObjectEpoch && throughSequence < log.checkpoint.Sequence {
		return recoveredState{}, 0, fmt.Errorf("checkpoint boundary exceeds requested Garage head")
	}
	frames := make(map[uint64]map[uint64]map[string]storage.Change, len(log.frames))
	for epoch, epochFrames := range log.frames {
		frames[epoch] = make(map[uint64]map[string]storage.Change, len(epochFrames))
		for sequence, changes := range epochFrames {
			frames[epoch][sequence] = changes
		}
	}
	if len(postgresFrames) > 0 {
		epochFrames := frames[throughEpoch]
		if epochFrames == nil {
			epochFrames = make(map[uint64]map[string]storage.Change)
			frames[throughEpoch] = epochFrames
		}
		for _, frame := range postgresFrames {
			if frame.Noop || frame.Sequence == 0 {
				return recoveredState{}, 0, fmt.Errorf("PostgreSQL contains an invalid frame")
			}
			if err := mergeFrame(epochFrames, frame); err != nil {
				return recoveredState{}, 0, err
			}
		}
	}

	values := cloneValues(log.checkpoint.Values)
	var applied uint64
	for epoch := log.checkpoint.ObjectEpoch; epoch <= throughEpoch; epoch++ {
		start := uint64(1)
		if epoch == log.checkpoint.ObjectEpoch {
			start = log.checkpoint.Sequence + 1
		}
		end := maxFrameSequence(frames[epoch])
		if epoch == throughEpoch {
			end = throughSequence
		}
		for sequence := start; sequence <= end; sequence++ {
			changes, ok := frames[epoch][sequence]
			if !ok {
				return recoveredState{}, 0, fmt.Errorf("frame log is not contiguous at epoch %d sequence %d", epoch, sequence)
			}
			if err := applyChanges(values, sequence, changes); err != nil {
				return recoveredState{}, 0, err
			}
			applied++
		}
		if epoch == ^uint64(0) {
			break
		}
	}
	return recoveredState{ObjectEpoch: throughEpoch, Sequence: throughSequence, Values: values}, applied, nil
}

func maxFrameSequence(frames map[uint64]map[string]storage.Change) uint64 {
	var result uint64
	for sequence := range frames {
		result = max(result, sequence)
	}
	return result
}

func checkpointForEpoch(checkpoint recoveredState, epoch uint64) uint64 {
	if checkpoint.ObjectEpoch == epoch {
		return checkpoint.Sequence
	}
	return 0
}

func contiguousEpochHead(frames map[uint64]map[string]storage.Change, after uint64) uint64 {
	for frames[after+1] != nil {
		after++
	}
	return after
}

func latestUploadedSequence(keys []string) (uint64, error) {
	type frameRange struct{ first, last uint64 }
	ranges := make([]frameRange, 0, len(keys))
	for _, key := range keys {
		parts := strings.SplitN(path.Base(key), "-", 3)
		if len(parts) != 3 {
			return 0, fmt.Errorf("frame object key %q is invalid", key)
		}
		first, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil || first == 0 {
			return 0, fmt.Errorf("frame object key %q has an invalid first sequence", key)
		}
		last, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil || last < first {
			return 0, fmt.Errorf("frame object key %q has an invalid last sequence", key)
		}
		ranges = append(ranges, frameRange{first: first, last: last})
	}
	sort.Slice(ranges, func(i, j int) bool {
		return ranges[i].first < ranges[j].first ||
			ranges[i].first == ranges[j].first && ranges[i].last < ranges[j].last
	})
	var head uint64
	for _, current := range ranges {
		if current.first > head+1 {
			break
		}
		head = max(head, current.last)
	}
	return head, nil
}

func framesAfterSequence(frames []storage.ChangeBatch, sequence uint64) []storage.ChangeBatch {
	for index, frame := range frames {
		if frame.Sequence > sequence {
			return frames[index:]
		}
	}
	return nil
}

func mergeFrame(frames map[uint64]map[string]storage.Change, frame storage.ChangeBatch) error {
	existing, ok := frames[frame.Sequence]
	if !ok {
		frames[frame.Sequence] = frame.Changes
		return nil
	}
	equal, err := equalChanges(existing, frame.Changes)
	if err != nil {
		return err
	}
	if !equal {
		return fmt.Errorf("duplicate frame sequence %d contains different changes", frame.Sequence)
	}
	return nil
}

func applyChanges(values map[string][]byte, sequence uint64, changes map[string]storage.Change) error {
	for key, change := range changes {
		switch change.Kind {
		case storage.PutChange:
			values[key] = append([]byte(nil), change.Value...)
		case storage.DeleteChange:
			delete(values, key)
		default:
			return fmt.Errorf("frame %d has invalid change kind %d", sequence, change.Kind)
		}
	}
	return nil
}

func equalChanges(left, right map[string]storage.Change) (bool, error) {
	leftEncoded, err := json.Marshal(left)
	if err != nil {
		return false, fmt.Errorf("encode frame changes: %w", err)
	}
	rightEncoded, err := json.Marshal(right)
	if err != nil {
		return false, fmt.Errorf("encode frame changes: %w", err)
	}
	return bytes.Equal(leftEncoded, rightEncoded), nil
}

func equalValues(left, right map[string][]byte) (bool, error) {
	leftEncoded, err := json.Marshal(left)
	if err != nil {
		return false, fmt.Errorf("encode checkpoint values: %w", err)
	}
	rightEncoded, err := json.Marshal(right)
	if err != nil {
		return false, fmt.Errorf("encode checkpoint values: %w", err)
	}
	return bytes.Equal(leftEncoded, rightEncoded), nil
}

func cloneValues(values map[string][]byte) map[string][]byte {
	result := make(map[string][]byte, len(values))
	for key, value := range values {
		result[key] = append([]byte(nil), value...)
	}
	return result
}
