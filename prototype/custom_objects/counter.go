package customobjects

import (
	"context"
	"encoding/binary"
	"fmt"
	"strconv"

	objectsdk "prototype/internal/object_sdk"
)

type Counter struct {
	count uint64
}

const counterKey = "count"

func (c *Counter) Init(ctx context.Context, storage objectsdk.Storage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	value, ok := storage.Get(counterKey)
	if !ok {
		storage.Put(counterKey, binary.LittleEndian.AppendUint64(nil, 0))
		return nil
	}

	if len(value) != 8 {
		return fmt.Errorf("decode counter state: got %d bytes, want 8", len(value))
	}
	c.count = binary.LittleEndian.Uint64(value)
	return nil
}

func (c *Counter) Handle(ctx context.Context, storage objectsdk.Storage, method string, _ []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch method {
	case "get":
	case "increment":
		c.count++
		storage.Put(counterKey, binary.LittleEndian.AppendUint64(nil, c.count))
	default:
		return nil, fmt.Errorf("unknown counter method %q", method)
	}

	return []byte(strconv.FormatUint(c.count, 10)), nil
}

func NewCounter(string, uint64) objectsdk.ObjectImpl {
	return &Counter{}
}
