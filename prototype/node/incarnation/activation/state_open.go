package activation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"prototype/internal/object_sdk/storage"

	"github.com/jackc/pgx/v5"
)

// open grants activation authority and reconstructs state from Garage plus the
// PostgreSQL staging log for an unsealed local object epoch.
func (o *Activation) open(
	requestCtx context.Context,
	objectKind string,
	objectID, objectEpoch, generation uint64,
) (recoveredState, error) {
	tx, err := o.pool.Begin(requestCtx)
	if err != nil {
		return recoveredState{}, err
	}
	defer tx.Rollback(requestCtx) //nolint:errcheck

	objectIDString := strconv.FormatUint(objectID, 10)
	var lastSequence int64
	var sealed bool
	var authorizedGeneration *uint64
	err = tx.QueryRow(requestCtx, `
SELECT sealed, last_sequence, authorized_generation
FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
FOR UPDATE
`, objectKind, objectIDString, int64(objectEpoch)).Scan(
		&sealed, &lastSequence, &authorizedGeneration,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return recoveredState{}, errObjectNotFound
	}
	if err != nil {
		return recoveredState{}, err
	}
	if lastSequence < 0 {
		return recoveredState{}, fmt.Errorf("%w: durability object epoch has a negative sequence", errDurabilityInternal)
	}
	if sealed {
		return recoveredState{}, errStaleObjectEpoch
	}
	if authorizedGeneration != nil && generation < *authorizedGeneration {
		return recoveredState{}, errStaleActivation
	}
	if _, err := tx.Exec(requestCtx, `
UPDATE durability_object_epochs
SET authorized_generation = CASE
        WHEN authorized_generation IS NULL OR authorized_generation < $3 THEN $3
        ELSE authorized_generation
    END
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $4
`, objectKind, objectIDString, strconv.FormatUint(generation, 10), int64(objectEpoch)); err != nil {
		return recoveredState{}, err
	}
	postgresFrames, err := readPostgresFrames(requestCtx, tx, objectKind, objectIDString,
		objectEpoch, uint64(lastSequence))
	if err != nil {
		return recoveredState{}, err
	}
	if err := tx.Commit(requestCtx); err != nil {
		return recoveredState{}, err
	}
	if o.startupState != nil {
		checkpoint := *o.startupState
		checkpoint.Values = cloneValues(checkpoint.Values)
		recovered, err := materializeEpoch(checkpoint, nil, postgresFrames, uint64(lastSequence))
		if err != nil {
			return recoveredState{}, fmt.Errorf("%w: startup state is corrupt: %v", errCorruptMaterializedState, err)
		}
		return recovered, nil
	}

	var checkpoint *recoveredState
	if o.checkpoints != nil {
		if epoch, sequence, values, ok := o.checkpoints.Get(objectKind, objectID); ok &&
			(epoch < objectEpoch || epoch == objectEpoch && sequence <= uint64(lastSequence)) {
			checkpoint = &recoveredState{ObjectEpoch: epoch, Sequence: sequence, Values: values}
		}
	}

	garage, err := o.readGarageLogFrom(requestCtx, objectKind, objectID, checkpoint)
	if err != nil {
		return recoveredState{}, err
	}
	garageThrough := contiguousEpochHead(garage.frames[objectEpoch], checkpointForEpoch(garage.checkpoint, objectEpoch))
	recovered, _, err := materializeGarageLog(garage, objectEpoch, uint64(lastSequence), postgresFrames)
	if err != nil {
		return recoveredState{}, fmt.Errorf("%w: committed durability state is corrupt: %v", errCorruptMaterializedState, err)
	}
	if o.checkpoints != nil {
		garageState, _, garageErr := materializeGarageLog(garage, objectEpoch, garageThrough, nil)
		if garageErr != nil {
			return recoveredState{}, fmt.Errorf("%w: Garage frame log is corrupt: %v", errCorruptMaterializedState, garageErr)
		}
		o.checkpoints.Put(objectKind, objectID, garageState.ObjectEpoch, garageState.Sequence, garageState.Values)
	}
	recovered.GarageThrough = garageThrough
	recovered.UploadBacklog = framesAfterSequence(postgresFrames, garageThrough)
	return recovered, nil
}

func readPostgresFrames(
	ctx context.Context,
	tx pgx.Tx,
	objectKind, objectID string,
	objectEpoch, lastSequence uint64,
) ([]storage.ChangeBatch, error) {
	rows, err := tx.Query(ctx, `
SELECT sequence, changes FROM durability_frames
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3 AND sequence <= $4
ORDER BY sequence
`, objectKind, objectID, int64(objectEpoch), int64(lastSequence))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	frames := make([]storage.ChangeBatch, 0)
	for rows.Next() {
		var sequence int64
		var encoded []byte
		if err := rows.Scan(&sequence, &encoded); err != nil {
			return nil, err
		}
		if sequence <= 0 {
			return nil, fmt.Errorf("%w: frame has an invalid sequence", errCorruptMaterializedState)
		}
		changes := make(map[string]storage.Change)
		if err := json.Unmarshal(encoded, &changes); err != nil {
			return nil, fmt.Errorf("%w: decode frame changes %d: %v", errCorruptMaterializedState, sequence, err)
		}
		frames = append(frames, storage.ChangeBatch{Sequence: uint64(sequence), Changes: changes})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return frames, nil
}
