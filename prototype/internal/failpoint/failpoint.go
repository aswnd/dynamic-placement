// Package failpoint provides deterministic fault injection.
package failpoint

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"

	"prototype/internal/eventlog"
)

const ExitCode = 86

const (
	NormalAfterExecution        = "normal.after_execution"
	NormalAfterPersistence      = "normal.after_persistence"
	FailoverAfterSourceSeal     = "failover.after_source_seal"
	FailoverAfterTailUpload     = "failover.after_tail_upload"
	FailoverAfterSourceDone     = "failover.after_source_done"
	FailoverAfterTargetActive   = "failover.after_target_active"
	RelocationAfterMarkDraining = "relocation.after_mark_draining"
	RelocationAfterDrain        = "relocation.after_drain"
	RelocationAfterSeal         = "relocation.after_seal"
	RelocationAfterCommit       = "relocation.after_commit"
	RelocationAfterReserve      = "relocation.after_reserve"
	RecoveryBeforeTargetActive  = "recovery.before_target_active"
	PrecopyAfterPassivePrepare  = "precopy.target_after_passive_prepare"
	PrecopyStopBeforeFinalFrame = "precopy.stop_before_final_frame"
	PrecopyStopBeforeTwoFrames  = "precopy.stop_before_two_final_frames"
	RelocationNotifyFailure     = "relocation.notification_failure"
)

var known = map[string]struct{}{
	NormalAfterExecution: {}, NormalAfterPersistence: {},
	FailoverAfterSourceSeal: {}, FailoverAfterTailUpload: {},
	FailoverAfterSourceDone: {}, FailoverAfterTargetActive: {},
	RelocationAfterMarkDraining: {}, RelocationAfterDrain: {},
	RelocationAfterSeal: {}, RelocationAfterCommit: {},
	RelocationAfterReserve: {}, RecoveryBeforeTargetActive: {},
	PrecopyAfterPassivePrepare: {}, PrecopyStopBeforeFinalFrame: {},
	PrecopyStopBeforeTwoFrames: {}, RelocationNotifyFailure: {},
}

type point struct {
	target uint64
	hits   atomic.Uint64
}

// Controller owns the failpoints configured for one node process.
type Controller struct {
	points   map[string]*point
	stateDir string
	exit     func(int)
}

// Validate checks a comma-separated list of names, optionally suffixed by
// "@N" to trigger on the Nth hit.
func Validate(spec string) error {
	_, err := parse(spec)
	return err
}

// New creates a controller. Marker files in stateDir make each configured
// point one-shot across restarts of the same container.
func New(spec, stateDir string) (*Controller, error) {
	points, err := parse(spec)
	if err != nil {
		return nil, err
	}
	if len(points) > 0 {
		if stateDir == "" {
			return nil, errors.New("failpoint state directory is empty")
		}
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return nil, fmt.Errorf("create failpoint state directory: %w", err)
		}
	}
	return &Controller{points: points, stateDir: stateDir, exit: os.Exit}, nil
}

// Hit records a named boundary and terminates the process when its configured
// hit count is reached. It is safe to call concurrently.
func (c *Controller) Hit(name string, attrs ...any) {
	hit, ok := c.activate(name)
	if !ok {
		return
	}
	values := make([]any, 0, len(attrs)+6)
	values = append(values, "name", name, "hit", hit, "action", "crash", "exit_code", ExitCode)
	values = append(values, attrs...)
	eventlog.Emit("failpoint_triggered", values...)
	c.exit(ExitCode)
}

// Trigger returns true once when a configured non-crashing failpoint reaches
// its hit count. The durable marker gives it the same restart semantics as Hit.
func (c *Controller) Trigger(name string, attrs ...any) bool {
	hit, ok := c.activate(name)
	if !ok {
		return false
	}
	values := make([]any, 0, len(attrs)+6)
	values = append(values, "name", name, "hit", hit, "action", "return_error")
	values = append(values, attrs...)
	eventlog.Emit("failpoint_triggered", values...)
	return true
}

func (c *Controller) activate(name string) (uint64, bool) {
	if c == nil {
		return 0, false
	}
	p := c.points[name]
	if p == nil {
		return 0, false
	}
	hit := p.hits.Add(1)
	if hit != p.target {
		return hit, false
	}
	marker := filepath.Join(c.stateDir, name)
	file, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return hit, false
	}
	if err != nil {
		eventlog.Emit("failpoint_error", "name", name, "hit", hit, "error", err.Error())
		return hit, false
	}
	_ = file.Close()
	return hit, true
}

func parse(spec string) (map[string]*point, error) {
	points := make(map[string]*point)
	if strings.TrimSpace(spec) == "" {
		return points, nil
	}
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		name, countText, hasCount := strings.Cut(entry, "@")
		if _, ok := known[name]; !ok {
			return nil, fmt.Errorf("unknown failpoint %q", name)
		}
		if _, duplicate := points[name]; duplicate {
			return nil, fmt.Errorf("duplicate failpoint %q", name)
		}
		count := uint64(1)
		if hasCount {
			parsed, err := strconv.ParseUint(countText, 10, 64)
			if err != nil || parsed == 0 {
				return nil, fmt.Errorf("failpoint %q has invalid hit count %q", name, countText)
			}
			count = parsed
		}
		points[name] = &point{target: count}
	}
	return points, nil
}
