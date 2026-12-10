package objectsdk

import "context"

type ObjectImpl interface {
	Init(ctx context.Context, storage Storage) error
	Handle(ctx context.Context, storage Storage, method string, payload []byte) ([]byte, error)
}

type Factory func(kind string, id uint64) ObjectImpl

type Storage interface {
	Get(key string) (value []byte, ok bool)
	GetPrefix(prefix string) map[string][]byte
	Put(key string, value []byte)
	Delete(key string)
}
