package storage

import "testing"

func TestStateBytesTracksRestoreOverwriteAndDelete(t *testing.T) {
	state := NewInMemoryStorage()
	state.Restore(map[string][]byte{"alpha": []byte("1234"), "b": []byte("xy")}, 7)
	if got, want := state.StateBytes(), uint64(12); got != want {
		t.Fatalf("StateBytes() after restore = %d, want %d", got, want)
	}

	state.Put("alpha", []byte("z"))
	if got, want := state.StateBytes(), uint64(9); got != want {
		t.Fatalf("StateBytes() after overwrite = %d, want %d", got, want)
	}
	state.Delete("b")
	if got, want := state.StateBytes(), uint64(6); got != want {
		t.Fatalf("StateBytes() after delete = %d, want %d", got, want)
	}
	state.Delete("missing")
	if got, want := state.StateBytes(), uint64(6); got != want {
		t.Fatalf("StateBytes() after missing delete = %d, want %d", got, want)
	}
}
