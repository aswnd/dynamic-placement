package incarnation

import (
	"strconv"
	"time"

	"prototype/internal/eventlog"
)

func (r *Incarnation) installLease(leaseID int64, validUntil time.Time) {
	r.leaseMu.Lock()
	r.leaseID = leaseID
	r.leaseValidUntil = validUntil
	r.leaseMu.Unlock()

	eventlog.Emit("runtime_incarnation_started",
		"runtime_id", r.runtimeID,
		"cluster_id", r.clusterID,
		"runtime_address", r.runtimeAddress,
		"incarnation_id", r.incarnationID(),
		"lease_id", leaseID,
		"lease_valid_until", validUntil,
	)
}

func (r *Incarnation) leaseIDValue() int64 {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	return r.leaseID
}

func (r *Incarnation) leaseDeadline() time.Time {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	return r.leaseValidUntil
}

// checkFenced returns true if the runtime is fenced. An expired local lease is
// fenced before the method returns.
func (r *Incarnation) checkFenced() bool {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()

	return r.checkAndFenceLocked(time.Now())
}

func (r *Incarnation) checkLease(leaseID int64) (matches bool, fenced bool) {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()

	if r.checkAndFenceLocked(time.Now()) {
		return false, true
	}
	return r.leaseID == leaseID, false
}

func (r *Incarnation) extendLease(validUntil time.Time) bool {
	r.leaseMu.Lock()
	if r.checkAndFenceLocked(time.Now()) || !validUntil.After(r.leaseValidUntil) {
		r.leaseMu.Unlock()
		return false
	}

	r.leaseValidUntil = validUntil
	leaseID := r.leaseID
	r.leaseMu.Unlock()
	eventlog.Emit("runtime_lease_renewed",
		"runtime_id", r.runtimeID,
		"cluster_id", r.clusterID,
		"incarnation_id", r.runtimeID+":"+strconv.FormatInt(leaseID, 10),
		"lease_id", leaseID,
		"lease_valid_until", validUntil,
	)
	return true
}

func (r *Incarnation) Fence() {
	r.FenceWithReason("explicit")

}

func (r *Incarnation) FenceWithReason(reason string) {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	r.fenceLocked(reason, time.Now())
}

func (r *Incarnation) Fenced() <-chan struct{} {
	return r.fenceCtx.Done()
}

func (r *Incarnation) checkAndFenceLocked(now time.Time) bool {
	if r.fenceCtx.Err() != nil {
		return true
	}
	if now.Before(r.leaseValidUntil) {
		return false
	}
	r.fenceLocked("local_lease_expired", now)
	return true
}

func (r *Incarnation) fenceLocked(reason string, now time.Time) {
	r.fenceOnce.Do(func() {
		eventlog.Emit("runtime_fenced",
			"runtime_id", r.runtimeID,
			"cluster_id", r.clusterID,
			"incarnation_id", r.runtimeID+":"+strconv.FormatInt(r.leaseID, 10),
			"lease_id", r.leaseID,
			"lease_valid_until", r.leaseValidUntil,
			"reason", reason,
			"fenced_at", now,
		)
		r.cancelFence()
	})
}

func (r *Incarnation) LogStopped(reason string) {
	eventlog.Emit("runtime_incarnation_stopped",
		"runtime_id", r.runtimeID,
		"cluster_id", r.clusterID,
		"incarnation_id", r.incarnationID(),
		"lease_id", r.leaseIDValue(),
		"reason", reason,
	)
}
