package node

import (
	"sync"

	"prototype/internal/activationtypes"
)

type cachedCheckpoint struct {
	objectEpoch uint64
	sequence    uint64
	values      map[string][]byte
}

type checkpointStore struct {
	mu          sync.RWMutex
	checkpoints map[activationtypes.Key]cachedCheckpoint
}

func newCheckpointStore() *checkpointStore {
	return &checkpointStore{checkpoints: make(map[activationtypes.Key]cachedCheckpoint)}
}

func (s *checkpointStore) Get(objectKind string, objectID uint64) (uint64, uint64, map[string][]byte, bool) {
	s.mu.RLock()
	checkpoint, ok := s.checkpoints[activationtypes.Key{Kind: objectKind, ID: objectID}]
	s.mu.RUnlock()
	if !ok {
		return 0, 0, nil, false
	}
	return checkpoint.objectEpoch, checkpoint.sequence, cloneCheckpointValues(checkpoint.values), true
}

func (s *checkpointStore) Put(objectKind string, objectID, objectEpoch, sequence uint64, values map[string][]byte) {
	key := activationtypes.Key{Kind: objectKind, ID: objectID}
	s.mu.Lock()
	defer s.mu.Unlock()
	if checkpoint, ok := s.checkpoints[key]; ok {
		if checkpoint.objectEpoch > objectEpoch ||
			(checkpoint.objectEpoch == objectEpoch && checkpoint.sequence > sequence) {
			return
		}
	}
	s.checkpoints[key] = cachedCheckpoint{
		objectEpoch: objectEpoch,
		sequence:    sequence,
		values:      cloneCheckpointValues(values),
	}
}

func cloneCheckpointValues(values map[string][]byte) map[string][]byte {
	clone := make(map[string][]byte, len(values))
	for key, value := range values {
		clone[key] = append([]byte(nil), value...)
	}
	return clone
}
