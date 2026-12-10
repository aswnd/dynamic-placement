package activation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/object_sdk/storage"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	errFrameConflict            = errors.New("frame version already contains different data")
	errSequenceConflict         = errors.New("frame sequence does not extend the object head")
	errWriteAuthorityNotGranted = errors.New("write authority not granted")
)

type persistedFrame struct {
	ObjectKind           string
	ObjectID             uint64
	ObjectEpoch          uint64
	Sequence             uint64
	ActivationGeneration uint64
	Changes              []byte
}

func (o *Activation) appendChanges(
	startupOrServingCtx context.Context,
	placement *nodev1.Placement,
	sequence uint64,
	generation uint64,
	changes map[string]storage.Change,
) (int, error) {
	for _, change := range changes {
		switch change.Kind {
		case storage.PutChange, storage.DeleteChange:
		default:
			return 0, status.Error(codes.Internal, "serialize durability frame")
		}
	}
	// encoding/json sorts map keys, so retries produce the same frame bytes.
	serializedChanges, err := json.Marshal(changes)
	if err != nil {
		return 0, status.Error(codes.Internal, "serialize durability frame")
	}
	err = o.appendFrame(startupOrServingCtx, persistedFrame{
		ObjectKind:           placement.GetObjectKind(),
		ObjectID:             placement.GetObjectId(),
		ObjectEpoch:          placement.GetObjectEpoch(),
		Sequence:             sequence,
		ActivationGeneration: generation,
		Changes:              serializedChanges,
	})
	if err != nil {
		return 0, appendError(startupOrServingCtx, err)
	}
	return len(serializedChanges), nil
}

// appendFrame validates and commits one exact extension of an object's head.
func (o *Activation) appendFrame(requestCtx context.Context, frame persistedFrame) error {
	tx, err := o.pool.Begin(requestCtx)
	if err != nil {
		return err
	}
	defer tx.Rollback(requestCtx) //nolint:errcheck

	objectIDString := strconv.FormatUint(frame.ObjectID, 10)
	var lastSequence int64
	var sealed bool
	var authorizedGeneration *uint64
	err = tx.QueryRow(requestCtx, `
SELECT sealed, authorized_generation, last_sequence
FROM durability_object_epochs
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
FOR UPDATE
`, frame.ObjectKind, objectIDString, int64(frame.ObjectEpoch)).Scan(
		&sealed, &authorizedGeneration, &lastSequence,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return errObjectNotFound
	}
	if err != nil {
		return err
	}
	if sealed {
		return errStaleObjectEpoch
	}
	if authorizedGeneration == nil {
		return errWriteAuthorityNotGranted
	}
	if frame.ActivationGeneration != *authorizedGeneration {
		return errStaleActivation
	}
	if frame.Sequence == 0 {
		return errSequenceConflict
	}

	if frame.Sequence <= uint64(lastSequence) {
		var activationGeneration uint64
		var changes []byte
		err := tx.QueryRow(requestCtx, `
SELECT activation_generation, changes FROM durability_frames
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3 AND sequence = $4
`, frame.ObjectKind, objectIDString, int64(frame.ObjectEpoch), int64(frame.Sequence)).Scan(&activationGeneration, &changes)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: committed frame %d/%d is missing", errDurabilityInternal, frame.ObjectEpoch, frame.Sequence)
		}
		if err != nil {
			return err
		}
		if activationGeneration != frame.ActivationGeneration || !bytes.Equal(changes, frame.Changes) {
			return errFrameConflict
		}
		return tx.Commit(requestCtx)
	}
	if frame.Sequence != uint64(lastSequence)+1 {
		return errSequenceConflict
	}

	if _, err := tx.Exec(requestCtx, `
INSERT INTO durability_frames (
    object_kind, object_id, object_epoch, sequence, activation_generation, changes
) VALUES ($1, $2, $3, $4, $5, $6)
`, frame.ObjectKind, objectIDString, int64(frame.ObjectEpoch), int64(frame.Sequence),
		strconv.FormatUint(frame.ActivationGeneration, 10), frame.Changes); err != nil {
		return err
	}
	if _, err := tx.Exec(requestCtx, `
UPDATE durability_object_epochs SET last_sequence = $4
WHERE object_kind = $1 AND object_id = $2 AND object_epoch = $3
`, frame.ObjectKind, objectIDString, int64(frame.ObjectEpoch), int64(frame.Sequence)); err != nil {
		return err
	}
	return tx.Commit(requestCtx)
}

func appendError(requestCtx context.Context, err error) error {
	if requestCtx.Err() != nil {
		return status.FromContextError(requestCtx.Err()).Err()
	}
	switch {
	case errors.Is(err, errObjectNotFound):
		return status.Error(codes.NotFound, "object epoch not found")
	case errors.Is(err, errFrameConflict):
		return status.Error(codes.AlreadyExists, "frame already contains different changes")
	case errors.Is(err, errStaleObjectEpoch):
		return status.Error(codes.FailedPrecondition, "object epoch is sealed")
	case errors.Is(err, errStaleActivation):
		return status.Error(codes.FailedPrecondition, "activation generation is stale")
	case errors.Is(err, errSequenceConflict):
		return status.Error(codes.FailedPrecondition, "frame sequence does not extend the object head")
	case errors.Is(err, errWriteAuthorityNotGranted):
		return status.Error(codes.FailedPrecondition, "write authority is not granted")
	case errors.Is(err, errDurabilityInternal), status.Code(err) == codes.Internal:
		return status.Error(codes.Internal, "append frame")
	default:
		return status.Error(codes.Unavailable, "append frame")
	}
}
