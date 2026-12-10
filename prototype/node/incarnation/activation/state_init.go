package activation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/object_sdk/storage"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (o *Activation) initializeObjectEpoch(ctx context.Context, placement *nodev1.Placement) error {
	var prepareTarget *eventlog.TimedEvent
	if placement.GetRecoverySourceObjectEpoch() != 0 {
		prepareTarget = o.startRecoveryEvent("recovery_postgres", "prepare_target")
	}
	prepared := o.prepared != nil
	if prepared && !preparedRelocationMatches(o.prepared, placement) {
		return status.Error(codes.FailedPrecondition, "prepared relocation does not match recovering epoch")
	}
	var exists bool
	var err error
	if prepared {
		exists, err = ensurePassiveLocalEpoch(ctx, o.pool, placement)
	} else {
		exists, err = localEpochExists(ctx, o.pool, placement)
		if err == nil && !exists {
			err = prepareLocalEpoch(ctx, o.pool, placement)
		}
	}
	if err != nil {
		err = runtimeOpenPostgresError(ctx, err)
		if prepareTarget != nil {
			prepareTarget.End(err)
		}
		return err
	}
	if prepareTarget != nil {
		prepareTarget.End(nil, "already_existed", exists)
	}
	if prepared {
		o.startupState = &recoveredState{
			ObjectEpoch: placement.GetObjectEpoch(),
			Values:      cloneValues(o.prepared.Values),
		}
		o.hitFailpoint(failpoint.RecoveryBeforeTargetActive, "startup_mode", "prepared_relocation")
		return o.establishObjectEpoch(ctx, placement, o.prepared.Proof)
	}
	target, err := o.readObjectEpoch(ctx, placement.GetObjectKind(), placement.GetObjectId(), placement.GetObjectEpoch())
	if err != nil {
		return err
	}
	if target.State == etcdmodel.ObjectEpochStateActive {
		return nil
	}
	if target.State != etcdmodel.ObjectEpochStateRecovering {
		return status.Error(codes.FailedPrecondition, "object epoch is not recoverable")
	}
	if placement.GetRecoverySourceObjectEpoch() != 0 {
		recovered, recoverErr := o.recoverSourceEpoch(ctx, placement)
		if recoverErr != nil {
			return recoverErr
		}
		o.startupState = &recoveredState{
			ObjectEpoch: placement.GetObjectEpoch(),
			Values:      recovered.Values,
		}
	}
	if placement.GetRecoverySourceObjectEpoch() != 0 {
		o.hitFailpoint(failpoint.RecoveryBeforeTargetActive, "startup_mode", "recovery")
	}
	if err := o.establishObjectEpoch(ctx, placement, nil); err != nil {
		return err
	}
	return nil
}

func (o *Activation) recoverSourceEpoch(
	ctx context.Context,
	placement *nodev1.Placement,
) (recoveredState, error) {
	sourceEpoch := placement.GetRecoverySourceObjectEpoch()
	source, err := o.readObjectEpoch(ctx, placement.GetObjectKind(), placement.GetObjectId(), sourceEpoch)
	if err != nil {
		return recoveredState{}, err
	}
	if source.ClusterID != placement.GetRecoverySourceClusterId() {
		return recoveredState{}, status.Error(codes.FailedPrecondition, "recovery source cluster changed")
	}
	if source.State == etcdmodel.ObjectEpochStateDone {
		if prefix, ok := o.localPrecopyRecoveryState(placement, source); ok {
			if prefix.Sequence == source.FinalSequence {
				return prefix, nil
			}
			return o.recoverDoneSourceEpochFrom(ctx, placement, source.FinalSequence, &prefix)
		}
		// A graceful relocation records the immutable final sequence only after
		// Garage contains the complete source epoch, so PostgreSQL is unnecessary.
		return o.recoverDoneSourceEpoch(ctx, placement, source.FinalSequence)
	}
	if source.State != etcdmodel.ObjectEpochStateActive {
		return recoveredState{}, status.Error(codes.FailedPrecondition, "recovery source was never active")
	}
	pool := o.clusterPools[placement.GetRecoverySourceClusterId()]
	if pool == nil {
		return recoveredState{}, status.Errorf(codes.FailedPrecondition,
			"no PostgreSQL connection configured for recovery cluster %q", placement.GetRecoverySourceClusterId())
	}

	seal := o.startRecoveryEvent("recovery_postgres", "seal_source")
	finalSequence, sealErr := sealRecoverySource(ctx, pool, placement)
	seal.End(sealErr, "last_sequence", finalSequence)
	if sealErr != nil {
		return recoveredState{}, runtimeOpenPostgresError(ctx, sealErr)
	}
	o.hitFailpoint(failpoint.FailoverAfterSourceSeal, "final_sequence", finalSequence)

	framePrefix := fmt.Sprintf("frames/%s/%d/%d/", url.PathEscape(placement.GetObjectKind()),
		placement.GetObjectId(), sourceEpoch)
	inspect := o.startRecoveryEvent("recovery_garage", "inspect_source")
	frameKeys, err := o.listObjectKeys(ctx, framePrefix)
	if err != nil {
		err = status.Error(codes.Unavailable, "inspect recovery source in object storage")
		inspect.End(err)
		return recoveredState{}, err
	}
	garageThrough, err := latestUploadedSequence(frameKeys)
	if err != nil || garageThrough > finalSequence {
		if err == nil {
			err = fmt.Errorf("Garage sequence %d exceeds source final sequence %d", garageThrough, finalSequence)
		}
		err = status.Error(codes.DataLoss, err.Error())
		inspect.End(err)
		return recoveredState{}, err
	}
	inspect.End(nil, "garage_through", garageThrough, "final_sequence", finalSequence)

	type garageResult struct {
		log garageLog
		err error
	}
	type postgresResult struct {
		frames       []storage.ChangeBatch
		encodedBytes int
		err          error
	}
	garageResults := make(chan garageResult, 1)
	postgresResults := make(chan postgresResult, 1)
	go func() {
		download := o.startRecoveryEvent("recovery_garage", "download_source")
		log, err := o.readGarageLog(ctx, placement.GetObjectKind(), placement.GetObjectId())
		if err != nil {
			download.End(err)
		} else {
			download.End(nil, "checkpoint_epoch", log.checkpoint.ObjectEpoch,
				"checkpoint_sequence", log.checkpoint.Sequence,
				"checkpoint_bytes", log.checkpointBytes,
				"frame_bytes", log.frameBytes,
				"encoded_bytes", log.checkpointBytes+log.frameBytes)
		}
		garageResults <- garageResult{log: log, err: err}
	}()
	go func() {
		readTail := o.startRecoveryEvent("recovery_postgres", "read_tail")
		frames, encodedBytes, err := readRecoveryTail(ctx, pool, placement, garageThrough, finalSequence)
		readTail.End(err, "after_sequence", garageThrough,
			"last_sequence", finalSequence, "frame_count", len(frames), "encoded_bytes", encodedBytes)
		postgresResults <- postgresResult{frames: frames, encodedBytes: encodedBytes, err: err}
	}()

	garage := <-garageResults
	postgres := <-postgresResults
	if garage.err != nil {
		return recoveredState{}, status.Error(codes.Unavailable, "download recovery state from object storage")
	}
	if postgres.err != nil {
		return recoveredState{}, runtimeOpenPostgresError(ctx, postgres.err)
	}
	replay := o.startRecoveryEvent("replay", "merge_recovery")
	recovered, _, err := materializeGarageLog(garage.log, sourceEpoch, finalSequence, postgres.frames)
	if err != nil {
		err = status.Error(codes.DataLoss, "recovery frame log is invalid")
		replay.End(err)
		return recoveredState{}, err
	}
	replay.End(nil, "final_sequence", finalSequence,
		"garage_through", garageThrough,
		"postgres_frame_count", len(postgres.frames),
		"postgres_encoded_bytes", postgres.encodedBytes,
		"logical_state_bytes", logicalStateBytes(recovered.Values))

	uploadTail := o.startRecoveryEvent("recovery_garage", "upload_tail")
	uploadedBytes, err := o.uploadFrameBatch(ctx, placement, sourceEpoch, postgres.frames)
	if err != nil {
		err = status.Error(codes.Unavailable, "upload missing recovery frames")
		uploadTail.End(err, "frame_count", len(postgres.frames), "encoded_bytes", uploadedBytes)
		return recoveredState{}, err
	}
	uploadTail.End(nil,
		"frame_count", len(postgres.frames),
		"last_sequence", finalSequence,
		"encoded_bytes", uploadedBytes)
	o.hitFailpoint(failpoint.FailoverAfterTailUpload, "final_sequence", finalSequence)
	if err := o.completeRecoverySource(ctx, placement, finalSequence); err != nil {
		return recoveredState{}, err
	}
	o.hitFailpoint(failpoint.FailoverAfterSourceDone, "final_sequence", finalSequence)
	return recovered, nil
}

func (o *Activation) localPrecopyRecoveryState(
	placement *nodev1.Placement,
	source etcdmodel.ObjectEpochRecord,
) (recoveredState, bool) {
	if source.State != etcdmodel.ObjectEpochStateDone {
		return recoveredState{}, false
	}
	o.latePreparedMu.Lock()
	prepared := o.latePrepared
	o.latePrepared = nil
	o.latePreparedMu.Unlock()
	if preparedRelocationMatches(prepared, placement) &&
		precopyIdentityMatchesCommittedSource(prepared.Identity, placement, source) &&
		prepared.Proof.GetFinalSequence() == source.FinalSequence {
		return recoveredState{ObjectEpoch: placement.GetRecoverySourceObjectEpoch(),
			Sequence: source.FinalSequence, Values: cloneValues(prepared.Values)}, true
	}
	for _, session := range o.passiveRelocations {
		if snapshot, ok := session.recoverySnapshot(placement, source); ok {
			return snapshot, true
		}
	}
	return recoveredState{}, false
}

func (o *Activation) recoverDoneSourceEpoch(
	ctx context.Context,
	placement *nodev1.Placement,
	finalSequence uint64,
) (recoveredState, error) {
	return o.recoverDoneSourceEpochFrom(ctx, placement, finalSequence, nil)
}

func (o *Activation) recoverDoneSourceEpochFrom(
	ctx context.Context,
	placement *nodev1.Placement,
	finalSequence uint64,
	prefix *recoveredState,
) (recoveredState, error) {
	sourceEpoch := placement.GetRecoverySourceObjectEpoch()
	download := o.startRecoveryEvent("recovery_garage", "download_completed_source")
	garage, err := o.readGarageLogFrom(ctx, placement.GetObjectKind(), placement.GetObjectId(), prefix)
	if err != nil {
		err = status.Error(codes.Unavailable, "download completed recovery source from object storage")
		download.End(err)
		return recoveredState{}, err
	}
	download.End(nil,
		"checkpoint_epoch", garage.checkpoint.ObjectEpoch,
		"checkpoint_sequence", garage.checkpoint.Sequence,
		"final_sequence", finalSequence,
		"checkpoint_bytes", garage.checkpointBytes,
		"downloaded_frames", len(garage.frames[sourceEpoch]),
		"frame_bytes", garage.frameBytes,
		"encoded_bytes", garage.checkpointBytes+garage.frameBytes,
	)

	replay := o.startRecoveryEvent("replay", "materialize_completed_source")
	garageThrough := maxFrameSequence(garage.frames[sourceEpoch])
	if garageThrough > finalSequence {
		err = status.Errorf(codes.DataLoss,
			"Garage sequence %d exceeds completed source final sequence %d", garageThrough, finalSequence)
		replay.End(err, "garage_through", garageThrough, "final_sequence", finalSequence)
		return recoveredState{}, err
	}
	recovered, applied, err := materializeGarageLog(garage, sourceEpoch, finalSequence, nil)
	if err != nil {
		err = status.Error(codes.DataLoss, "completed recovery source Garage log is incomplete")
		replay.End(err, "garage_through", garageThrough, "final_sequence", finalSequence)
		return recoveredState{}, err
	}
	replay.End(nil,
		"garage_through", garageThrough,
		"final_sequence", finalSequence,
		"applied_frames", applied,
		"logical_state_bytes", logicalStateBytes(recovered.Values))
	return recovered, nil
}

func localEpochExists(ctx context.Context, pool *pgxpool.Pool, placement *nodev1.Placement) (bool, error) {
	var sealed bool
	err := pool.QueryRow(ctx, `
SELECT sealed FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
`, placement.GetObjectKind(), strconv.FormatUint(placement.GetObjectId(), 10),
		int64(placement.GetObjectEpoch())).Scan(&sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if sealed {
		return false, errStaleObjectEpoch
	}
	return true, nil
}

func ensurePassiveLocalEpoch(
	ctx context.Context,
	pool *pgxpool.Pool,
	placement *nodev1.Placement,
) (bool, error) {
	exists, err := passiveLocalEpochExists(ctx, pool, placement)
	if err != nil || exists {
		return exists, err
	}
	if err := prepareLocalEpoch(ctx, pool, placement); err != nil {
		return false, err
	}
	exists, err = passiveLocalEpochExists(ctx, pool, placement)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, fmt.Errorf("%w: prepared local epoch is absent", errDurabilityInternal)
	}
	return false, nil
}

func passiveLocalEpochExists(
	ctx context.Context,
	pool *pgxpool.Pool,
	placement *nodev1.Placement,
) (bool, error) {
	var sealed bool
	var lastSequence int64
	var authorizedGeneration *uint64
	err := pool.QueryRow(ctx, `
SELECT sealed, last_sequence, authorized_generation
FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
`, placement.GetObjectKind(), strconv.FormatUint(placement.GetObjectId(), 10),
		int64(placement.GetObjectEpoch())).Scan(&sealed, &lastSequence, &authorizedGeneration)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := validatePassiveLocalEpoch(sealed, lastSequence, authorizedGeneration); err != nil {
		return false, err
	}
	return true, nil
}

func validatePassiveLocalEpoch(sealed bool, lastSequence int64, authorizedGeneration *uint64) error {
	if sealed || lastSequence != 0 || authorizedGeneration != nil {
		return fmt.Errorf("%w: pre-copy target epoch is not passive", errDurabilityInternal)
	}
	return nil
}

func prepareLocalEpoch(ctx context.Context, pool *pgxpool.Pool, placement *nodev1.Placement) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	objectID := strconv.FormatUint(placement.GetObjectId(), 10)
	if err := lockObjectForSeal(ctx, tx, placement.GetObjectKind(), objectID); err != nil {
		return err
	}
	var latestEpoch int64
	var latestSealed bool
	err = tx.QueryRow(ctx, `
SELECT object_epoch, sealed FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2
ORDER BY object_epoch DESC LIMIT 1 FOR UPDATE
`, placement.GetObjectKind(), objectID).Scan(&latestEpoch, &latestSealed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return err
	case uint64(latestEpoch) > placement.GetObjectEpoch():
		return errStaleObjectEpoch
	case uint64(latestEpoch) == placement.GetObjectEpoch():
		if latestSealed {
			return errStaleObjectEpoch
		}
		return tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO durability_object_epochs (object_kind, object_id, object_epoch)
VALUES ($1, $2, $3)
`, placement.GetObjectKind(), objectID, int64(placement.GetObjectEpoch())); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func sealRecoverySource(
	ctx context.Context,
	pool *pgxpool.Pool,
	placement *nodev1.Placement,
) (uint64, error) {
	return sealObjectEpoch(
		ctx,
		pool,
		placement.GetObjectKind(),
		placement.GetObjectId(),
		placement.GetRecoverySourceObjectEpoch(),
	)
}

func sealObjectEpoch(
	ctx context.Context,
	pool *pgxpool.Pool,
	objectKind string,
	objectID uint64,
	objectEpoch uint64,
) (uint64, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	objectIDString := strconv.FormatUint(objectID, 10)
	var sealed bool
	var lastSequence int64
	err = tx.QueryRow(ctx, `
SELECT sealed, last_sequence FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
FOR UPDATE
`, objectKind, objectIDString, int64(objectEpoch)).Scan(&sealed, &lastSequence)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, errObjectNotFound
	}
	if err != nil {
		return 0, err
	}
	if lastSequence < 0 {
		return 0, fmt.Errorf("%w: invalid source frame head", errDurabilityInternal)
	}
	if !sealed {
		if _, err := tx.Exec(ctx, `
UPDATE durability_object_epochs
SET sealed = TRUE, authorized_generation = NULL
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
`, objectKind, objectIDString, int64(objectEpoch)); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return uint64(lastSequence), nil
}

func readRecoveryTail(
	ctx context.Context,
	pool *pgxpool.Pool,
	placement *nodev1.Placement,
	afterSequence, lastSequence uint64,
) ([]storage.ChangeBatch, int, error) {
	if afterSequence > lastSequence {
		return nil, 0, fmt.Errorf("%w: Garage sequence exceeds source epoch head", errDurabilityInternal)
	}
	rows, err := pool.Query(ctx, `
SELECT sequence, changes FROM durability_frames
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
  AND sequence > $4 AND sequence <= $5
ORDER BY sequence
`, placement.GetObjectKind(), strconv.FormatUint(placement.GetObjectId(), 10),
		int64(placement.GetRecoverySourceObjectEpoch()), int64(afterSequence), int64(lastSequence))
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	frames := make([]storage.ChangeBatch, 0, lastSequence-afterSequence)
	encodedBytes := 0
	expected := afterSequence + 1
	for rows.Next() {
		var sequence int64
		var encoded []byte
		if err := rows.Scan(&sequence, &encoded); err != nil {
			return nil, encodedBytes, err
		}
		encodedBytes += len(encoded)
		if uint64(sequence) != expected {
			return nil, encodedBytes, fmt.Errorf("%w: recovery frame log is not contiguous at sequence %d", errDurabilityInternal, expected)
		}
		changes := make(map[string]storage.Change)
		if err := json.Unmarshal(encoded, &changes); err != nil {
			return nil, encodedBytes, fmt.Errorf("%w: decode recovery frame %d: %v", errDurabilityInternal, sequence, err)
		}
		frames = append(frames, storage.ChangeBatch{Sequence: uint64(sequence), Changes: changes})
		expected++
	}
	if err := rows.Err(); err != nil {
		return nil, encodedBytes, err
	}
	if expected != lastSequence+1 {
		return nil, encodedBytes, fmt.Errorf("%w: recovery frame log ends at %d, expected %d", errDurabilityInternal, expected-1, lastSequence)
	}
	return frames, encodedBytes, nil
}

func logicalStateBytes(values map[string][]byte) uint64 {
	var total uint64
	for key, value := range values {
		total += uint64(len(key) + len(value))
	}
	return total
}

func lockObjectForSeal(ctx context.Context, tx pgx.Tx, objectKind, objectID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, objectKind+"/"+objectID)
	return err
}
