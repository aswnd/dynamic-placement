package failpoint

import (
	"os"
	"path/filepath"
	"testing"
)

func TestHitTriggersAtConfiguredCountOnlyOnce(t *testing.T) {
	stateDir := t.TempDir()
	controller, err := New(NormalAfterPersistence+"@2", stateDir)
	if err != nil {
		t.Fatal(err)
	}
	var exits []int
	controller.exit = func(code int) { exits = append(exits, code) }

	controller.Hit(NormalAfterPersistence)
	if len(exits) != 0 {
		t.Fatalf("first hit exited: %v", exits)
	}
	controller.Hit(NormalAfterPersistence)
	controller.Hit(NormalAfterPersistence)
	if len(exits) != 1 || exits[0] != ExitCode {
		t.Fatalf("exits = %v, want [%d]", exits, ExitCode)
	}
	if _, err := os.Stat(filepath.Join(stateDir, NormalAfterPersistence)); err != nil {
		t.Fatalf("marker was not persisted: %v", err)
	}

	restarted, err := New(NormalAfterPersistence, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	restarted.exit = func(code int) { exits = append(exits, code) }
	restarted.Hit(NormalAfterPersistence)
	if len(exits) != 1 {
		t.Fatalf("persisted marker did not disarm restart: %v", exits)
	}
}

func TestValidateRejectsInvalidSpecs(t *testing.T) {
	for _, spec := range []string{"unknown", NormalAfterExecution + "@0", NormalAfterExecution + "@x", NormalAfterExecution + "," + NormalAfterExecution} {
		if err := Validate(spec); err == nil {
			t.Errorf("Validate(%q) succeeded", spec)
		}
	}
}

func TestTriggerReturnsTrueAtConfiguredCountOnlyOnce(t *testing.T) {
	controller, err := New(RelocationNotifyFailure+"@2", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if controller.Trigger(RelocationNotifyFailure) {
		t.Fatal("first hit triggered")
	}
	if !controller.Trigger(RelocationNotifyFailure) {
		t.Fatal("second hit did not trigger")
	}
	if controller.Trigger(RelocationNotifyFailure) {
		t.Fatal("failpoint triggered more than once")
	}
}
