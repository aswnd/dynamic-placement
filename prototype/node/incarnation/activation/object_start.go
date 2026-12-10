package activation

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (o *Activation) createObject() (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = status.Error(codes.Unknown, "object factory failed")
		}
	}()

	o.object = o.factory(o.key.Kind, o.key.ID)
	return nil
}

func (o *Activation) initializeObject(startupCtx context.Context) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = status.Error(codes.Unknown, "object initialization failed")
		}
	}()

	if err := o.object.Init(startupCtx, o.storage); err != nil {
		return status.Error(codes.Unknown, "object initialization failed")
	}
	batch := o.storage.GetChangesAndReset()
	err = o.persistChanges(startupCtx, batch)
	if err != nil {
		return runtimePersistenceError(err, false)
	}
	if !batch.Noop {
		o.persistedThrough.Store(batch.Sequence)
		select {
		case o.uploadQueue <- batch:
		case <-startupCtx.Done():
			return status.FromContextError(startupCtx.Err()).Err()
		}
	}
	return nil
}
