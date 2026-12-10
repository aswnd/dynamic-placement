package incarnation

import "testing"

func TestParseRelocationMode(t *testing.T) {
	for _, want := range []RelocationMode{
		RelocationModeReleaseThenAssign,
		RelocationModeReleaseThenAssignEager,
		RelocationModePrecopy,
	} {
		got, err := ParseRelocationMode(string(want))
		if err != nil {
			t.Fatalf("ParseRelocationMode(%q) error = %v", want, err)
		}
		if got != want {
			t.Fatalf("ParseRelocationMode(%q) = %q, want %q", want, got, want)
		}
	}
	if _, err := ParseRelocationMode("eager"); err == nil {
		t.Fatal("ParseRelocationMode(eager) succeeded, want validation error")
	}
}

func TestNewRelocationMode(t *testing.T) {
	defaultMode := New("RT-1", "runtime:9090", "eu", nil, Dependencies{}, nil)
	if defaultMode.relocationMode != RelocationModePrecopy {
		t.Fatalf("default relocation mode = %q, want %q", defaultMode.relocationMode, RelocationModePrecopy)
	}

	eager := New("RT-1", "runtime:9090", "eu", nil, Dependencies{
		RelocationMode: RelocationModeReleaseThenAssignEager,
	}, nil)
	if eager.relocationMode != RelocationModeReleaseThenAssignEager {
		t.Fatalf("configured relocation mode = %q, want %q", eager.relocationMode, RelocationModeReleaseThenAssignEager)
	}
}
