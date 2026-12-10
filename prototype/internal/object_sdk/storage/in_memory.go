package storage

import (
	"strings"
)

type ChangeKind uint8

const (
	PutChange ChangeKind = iota + 1
	DeleteChange
)

type Change struct {
	Kind  ChangeKind `json:"kind"`
	Value []byte     `json:"value"`
}

type ChangeBatch struct {
	Sequence uint64            `json:"sequence"`
	Changes  map[string]Change `json:"changes"`
	Noop     bool              `json:"-"`
}

type InMemoryStorage struct {
	state      map[string][]byte
	changes    map[string]Change
	sequence   uint64
	stateBytes uint64
}

func NewInMemoryStorage() *InMemoryStorage {
	return &InMemoryStorage{
		state:   make(map[string][]byte),
		changes: make(map[string]Change),
	}
}

// Restore replaces activation state without recording recovered values as new
// mutations. It is called only during activation startup.
func (s *InMemoryStorage) Restore(values map[string][]byte, lastSequence uint64) {
	s.state = make(map[string][]byte, len(values))
	s.stateBytes = 0
	for key, value := range values {
		s.state[key] = clone(value)
		s.stateBytes += uint64(len(key) + len(value))
	}
	s.changes = make(map[string]Change)
	s.sequence = lastSequence
}

// StateBytes returns the logical key and value bytes currently held by the
// object. Serialization overhead is intentionally excluded so the value is
// stable across durability encodings.
func (s *InMemoryStorage) StateBytes() uint64 {
	return s.stateBytes
}

func (s *InMemoryStorage) Get(key string) ([]byte, bool) {
	value, ok := s.state[key]
	if !ok {
		return nil, false
	}
	return clone(value), true
}

func (s *InMemoryStorage) GetPrefix(prefix string) map[string][]byte {
	values := make(map[string][]byte)
	for key, value := range s.state {
		if strings.HasPrefix(key, prefix) {
			values[key] = clone(value)
		}
	}
	return values
}

func (s *InMemoryStorage) Put(key string, value []byte) {
	if previous, ok := s.state[key]; ok {
		s.stateBytes -= uint64(len(key) + len(previous))
	}
	storedValue := clone(value)
	s.state[key] = storedValue
	s.stateBytes += uint64(len(key) + len(storedValue))
	s.changes[key] = Change{
		Kind:  PutChange,
		Value: clone(storedValue),
	}
}

func (s *InMemoryStorage) Delete(key string) {
	value, ok := s.state[key]
	if !ok {
		return
	}
	s.stateBytes -= uint64(len(key) + len(value))
	delete(s.state, key)
	s.changes[key] = Change{Kind: DeleteChange}
}

func (s *InMemoryStorage) GetChangesAndReset() ChangeBatch {
	changes := s.changes
	s.changes = make(map[string]Change)
	if len(changes) == 0 {
		return ChangeBatch{Changes: changes, Noop: true}
	}
	s.sequence++
	return ChangeBatch{Sequence: s.sequence, Changes: changes}
}

func clone(value []byte) []byte {
	return append([]byte(nil), value...)
}
