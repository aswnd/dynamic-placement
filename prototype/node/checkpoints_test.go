package node

import "testing"

func TestCheckpointStoreCopiesValues(t *testing.T) {
	store := newCheckpointStore()
	original := map[string][]byte{"count": {1}}
	store.Put("counter", 7, 2, 0, original)
	original["count"][0] = 9

	epoch, sequence, first, ok := store.Get("counter", 7)
	if !ok || epoch != 2 || sequence != 0 || first["count"][0] != 1 {
		t.Fatalf("Get() = (%d, %d, %v, %t), want immutable epoch-2 sequence-zero checkpoint", epoch, sequence, first, ok)
	}
	first["count"][0] = 8
	_, _, second, ok := store.Get("counter", 7)
	if !ok || second["count"][0] != 1 {
		t.Fatalf("second Get() = (%v, %t), want independent value copy", second, ok)
	}
}

func TestCheckpointStoreKeepsNewestCheckpoint(t *testing.T) {
	store := newCheckpointStore()
	store.Put("counter", 7, 2, 4, map[string][]byte{"count": {4}})
	store.Put("counter", 7, 2, 3, map[string][]byte{"count": {3}})
	store.Put("counter", 7, 1, 9, map[string][]byte{"count": {9}})

	epoch, sequence, values, ok := store.Get("counter", 7)
	if !ok || epoch != 2 || sequence != 4 || values["count"][0] != 4 {
		t.Fatalf("Get() = (%d, %d, %v, %t), want epoch 2 sequence 4", epoch, sequence, values, ok)
	}
}
