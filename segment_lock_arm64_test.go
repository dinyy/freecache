//go:build arm64

package freecache

import (
	"runtime"
	"testing"
	"time"
	"unsafe"
)

func TestReadSpinProbe(t *testing.T) {
	if unsafe.Sizeof(segment{})%64 != 0 {
		t.Fatal("segment stride is not cache-line aligned")
	}
	var seg segment
	lockAndCheck := func(want uint32) {
		t.Helper()
		seg.lockRead()
		if seg.mu.TryLock() {
			seg.mu.Unlock()
			t.Fatal("read lock was not held")
		}
		defer seg.mu.Unlock()
		if got := seg.spinState.Load(); got != want {
			t.Fatalf("spin mode = %d, want %d", got, want)
		}
	}

	seg.hitCount.Store(spinProbeInterval - 2)
	seg.recordHit()
	if seg.spinState.Load() != spinOff {
		t.Fatal("probe scheduled before the sampling interval")
	}
	seg.recordHit()
	if seg.spinState.Load() != spinProbe {
		t.Fatal("probe not scheduled")
	}
	lockAndCheck(spinOff) // no contention: turn off the spin hint

	seg.spinState.Store(spinActive)
	seg.hitCount.Store(spinActiveInterval - 2)
	seg.recordHit()
	lockAndCheck(spinActive)
	seg.recordHit()
	if seg.spinState.Load() != spinProbe {
		t.Fatal("active spin mode was not resampled")
	}
	lockAndCheck(spinOff)

	seg.spinState.Store(spinActive)
	seg.mu.Lock()
	seg.resetStatistics()
	seg.mu.Unlock()
	if seg.spinState.Load() != spinOff || seg.hitCount.Load() != 0 {
		t.Fatal("statistics reset did not clear the contention hint")
	}
}

func TestRegularLockWaiters(t *testing.T) {
	var seg segment
	seg.mu.Lock()
	locked := true
	defer func() {
		if locked {
			seg.mu.Unlock()
		}
	}()
	seg.spinState.Store(spinActive)

	const workers = 2
	done := make(chan struct{}, workers)
	for i := 0; i < workers; i++ {
		go func() {
			seg.lockRegular()
			seg.mu.Unlock()
			done <- struct{}{}
		}()
	}

	deadline := time.Now().Add(5 * time.Second)
	for seg.spinState.Load()&^spinModeMask != workers*spinWaiterUnit {
		if time.Now().After(deadline) {
			t.Fatal("regular waiters did not register")
		}
		runtime.Gosched()
	}
	want := spinActive + workers*spinWaiterUnit
	seg.scheduleSpinProbe(spinActiveInterval)
	if got := seg.spinState.Load(); got != want {
		t.Fatalf("probe changed state with pending waiters: got %d, want %d", got, want)
	}

	seg.resetStatistics()
	if got := seg.spinState.Load(); got != workers*spinWaiterUnit {
		t.Fatalf("reset lost pending waiters: got %d, want %d", got, workers*spinWaiterUnit)
	}
	seg.mu.Unlock()
	locked = false
	for i := 0; i < workers; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("regular waiter did not acquire the mutex")
		}
	}
	if got := seg.spinState.Load(); got != spinOff {
		t.Fatalf("pending waiters were not cleared: got %d", got)
	}
}
