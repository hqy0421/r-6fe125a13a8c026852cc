package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sanjeepan23/pgmux/internal/config"
)

// scriptedDialer fails while down and delegates to a real Dialer once healthy. It counts
// attempts so tests can prove the pool limited its dials during an outage.
type scriptedDialer struct {
	real     backendDialer
	mu       sync.Mutex
	healthy  bool
	attempts atomic.Int64
}

func (d *scriptedDialer) Dial(ctx context.Context, login Login) (*Conn, error) {
	d.attempts.Add(1)
	d.mu.Lock()
	healthy := d.healthy
	d.mu.Unlock()
	if !healthy {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}
	return d.real.Dial(ctx, login)
}

func (d *scriptedDialer) setHealthy(v bool) {
	d.mu.Lock()
	d.healthy = v
	d.mu.Unlock()
}

func recoverySettings(size int) config.PoolSettings {
	st := settings(size)
	st.FailureThreshold = 3
	st.BackoffStart = 20 * time.Millisecond
	st.BackoffMax = 80 * time.Millisecond
	st.ProbeInterval = 20 * time.Millisecond
	st.RecoveryStep = 1
	st.RecoveryInterval = 20 * time.Millisecond
	return st
}

func newScriptedPool(t *testing.T, srv *fakeServer, st config.PoolSettings) (*Pool, *scriptedDialer) {
	t.Helper()
	sd := &scriptedDialer{real: srv.dialer(t)()}
	p := newPool(Key{User: "u", Database: "db"}, st, Login{User: "u"}, func() backendDialer { return sd })
	t.Cleanup(p.close)
	return p, sd
}

func waitForState(t *testing.T, p *Pool, want string, timeout time.Duration) Stats {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		s := p.Stats()
		if s.BackendState == want {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("pool never reached state %q; last stats: %+v", want, p.Stats())
	return Stats{}
}

// A threshold of consecutive backend failures opens the window, and until then the pool behaves normally.
func TestRecoveryOpensAfterConsecutiveFailures(t *testing.T) {
	srv := newFakeServer(t)
	p, sd := newScriptedPool(t, srv, recoverySettings(4))

	for i := 0; i < 3; i++ {
		if _, err := p.Acquire(context.Background()); err == nil {
			t.Fatal("expected dial failure")
		}
		if got := p.Stats().BackendState; i < 2 && got != StateHealthy {
			t.Fatalf("after %d failures state = %q, want healthy until threshold", i+1, got)
		}
	}
	s := waitForState(t, p, StateBackoff, time.Second)
	if s.DialFailures != 3 {
		t.Fatalf("dial failures = %d, want 3", s.DialFailures)
	}
	// During backoff, Acquire fails fast without any further dial: the budget is protected.
	before := sd.attempts.Load()
	for i := 0; i < 5; i++ {
		if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("err = %v, want ErrBackendUnavailable", err)
		}
	}
	if sd.attempts.Load() != before {
		t.Fatalf("backoff issued %d extra dials, want 0", sd.attempts.Load()-before)
	}
}

// Only restricted probes run during the window: one at a time, on a backoff schedule.
func TestRecoveryProbesAreRestrictedAndExponential(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(4)
	st.BackoffStart = 30 * time.Millisecond
	st.BackoffMax = 120 * time.Millisecond
	// No probe-interval clamp here, so the exponential backoff alone spaces the probes.
	st.ProbeInterval = time.Second
	p, sd := newScriptedPool(t, srv, st)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = p.Acquire(context.Background())
	}
	waitForState(t, p, StateBackoff, time.Second)

	// Drive maintenance for ~300ms with the backend still down and count probe attempts.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		p.maintain(context.Background())
		time.Sleep(5 * time.Millisecond)
	}
	attempts := sd.attempts.Load() - int64(st.FailureThreshold)
	if attempts < 2 {
		t.Fatalf("expected repeated probes, got %d", attempts)
	}
	// Backoff 30 -> 60 -> 120 -> 120 ... within 300ms that is at most ~4 probes, and
	// never a burst: a tight loop would blow through this bound.
	if attempts > 5 {
		t.Fatalf("probes were not throttled: %d attempts in 300ms", attempts)
	}
	if state := p.Stats().BackendState; state != StateBackoff && state != StateProbing {
		t.Fatalf("state = %q, want backoff/probing while backend is down", state)
	}
}

// probe_interval caps the spacing between probes even when backoff would make it longer.
func TestProbeIntervalClampsBackoff(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(4)
	st.BackoffStart = 100 * time.Millisecond
	st.BackoffMax = time.Second
	st.ProbeInterval = 25 * time.Millisecond
	p, sd := newScriptedPool(t, srv, st)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = p.Acquire(context.Background())
	}
	waitForState(t, p, StateBackoff, time.Second)
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		p.maintain(context.Background())
		time.Sleep(2 * time.Millisecond)
	}
	// With a 25ms clamp over 200ms there must be several probes, far more than the
	// 100ms+ backoff alone would allow (~2).
	attempts := sd.attempts.Load() - int64(st.FailureThreshold)
	if attempts < 4 {
		t.Fatalf("probe interval not applied: only %d probes in 200ms", attempts)
	}
}

// A successful probe moves the pool through recovering with a ramped cap, then back to healthy.
func TestRecoveryProbeSuccessRampsCapacity(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(3)
	p, sd := newScriptedPool(t, srv, st)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = p.Acquire(context.Background())
	}
	waitForState(t, p, StateBackoff, time.Second)

	sd.setHealthy(true)
	// Keep driving maintenance until the backoff delay elapses and the probe launches.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && p.Stats().BackendState == StateBackoff {
		p.maintain(context.Background())
		time.Sleep(5 * time.Millisecond)
	}
	waitForState(t, p, StateRecovering, time.Second)

	if s := p.Stats(); s.EffectiveMax != 1 || s.ServersIdle != 1 {
		t.Fatalf("after probe: %+v, want cap 1 and one idle probe conn", s)
	}
	// Ramp one step per interval until max_size. The manager ticks maintain() once a second
	// in production; here drive it until the window closes.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p.maintain(context.Background())
		if p.Stats().BackendState == StateHealthy {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if s := p.Stats(); s.EffectiveMax != 3 || s.BackendState != StateHealthy {
		t.Fatalf("after ramp: %+v, want healthy with full cap", s)
	}
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after recovery: %v", err)
	}
	p.Release(c)
	if p.Stats().DialFailures != 0 {
		t.Fatal("failure streak was not reset by recovery")
	}
}

// A normal full pool waits and returns ErrWaitTimeout; it never opens the recovery window.
func TestFullPoolDoesNotTriggerRecovery(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(1)
	st.QueryWaitTimeout = 30 * time.Millisecond
	// Use the healthy fake server directly: a full pool must not dial at all, so the
	// distinction between "full" and "backend down" is what this test pins down.
	p := newTestPool(t, srv, st)

	held, _ := p.Acquire(context.Background())
	_, err := p.Acquire(context.Background())
	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	if s := p.Stats(); s.BackendState != StateHealthy || s.DialFailures != 0 {
		t.Fatalf("full pool changed recovery state: %+v", s)
	}
	p.Release(held)
}

// slowDialer blocks until the caller's context ends, then reports the context error.
type slowDialer struct {
	attempts atomic.Int64
}

func (d *slowDialer) Dial(ctx context.Context, _ Login) (*Conn, error) {
	d.attempts.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// A client that cancels while a dial is in flight does not count as a backend failure.
func TestCanceledDialDoesNotTriggerRecovery(t *testing.T) {
	st := recoverySettings(1) // threshold 1: any counted failure would open the window
	sd := &slowDialer{}
	p := newPool(Key{User: "u", Database: "db"}, st, Login{User: "u"}, func() backendDialer { return sd })
	t.Cleanup(p.close)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	if _, err := p.Acquire(ctx); err == nil {
		t.Fatal("expected dial to fail")
	}
	if s := p.Stats(); s.BackendState != StateHealthy || s.DialFailures != 0 {
		t.Fatalf("canceled client opened recovery: %+v", s)
	}
	if sd.attempts.Load() != 1 {
		t.Fatalf("dial attempts = %d, want 1", sd.attempts.Load())
	}
}

// Warm-up (min_size) dials are suppressed while the window is open.
func TestWarmupSuppressedDuringWindow(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(4)
	st.MinSize = 3
	p, sd := newScriptedPool(t, srv, st)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = p.Acquire(context.Background())
	}
	waitForState(t, p, StateBackoff, time.Second)
	before := sd.attempts.Load()
	for i := 0; i < 5; i++ {
		p.maintain(context.Background())
		time.Sleep(5 * time.Millisecond)
	}
	// Only probes may run; min_size warm-up must not add parallel dials.
	if got := sd.attempts.Load() - before; got > 3 {
		t.Fatalf("warm-up leaked %d dials during the window", got)
	}
	if total := p.Stats().ServersTotal; total != 0 {
		t.Fatalf("pool opened %d connections during outage", total)
	}
}

// One backend being down is isolated: another pool on a healthy backend keeps serving.
func TestRecoveryIsPerPool(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(2)
	down, sdDown := newScriptedPool(t, srv, st)
	upDialer := &scriptedDialer{real: srv.dialer(t)(), healthy: true}
	up := newPool(Key{User: "u", Database: "other"}, st, Login{User: "u"}, func() backendDialer { return upDialer })
	t.Cleanup(up.close)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = down.Acquire(context.Background())
	}
	waitForState(t, down, StateBackoff, time.Second)

	c, err := up.Acquire(context.Background())
	if err != nil {
		t.Fatalf("healthy pool blocked by another pool's outage: %v", err)
	}
	up.Release(c)
	if s := up.Stats(); s.BackendState != StateHealthy {
		t.Fatalf("healthy pool state = %q", s.BackendState)
	}
	if sdDown.attempts.Load() == 0 {
		t.Fatal("down pool recorded no dial attempts")
	}
	if upDialer.attempts.Load() == 0 {
		t.Fatal("healthy pool never dialed")
	}
}

// Disabling the feature via a zero threshold leaves legacy behavior: failures never open a window.
func TestRecoveryDisabledByZeroThreshold(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(2)
	st.FailureThreshold = 0
	p, _ := newScriptedPool(t, srv, st)
	for i := 0; i < 10; i++ {
		if _, err := p.Acquire(context.Background()); err == nil {
			t.Fatal("expected dial failure")
		}
	}
	if s := p.Stats(); s.BackendState != StateHealthy {
		t.Fatalf("state = %q, want healthy with feature disabled", s.BackendState)
	}
}

// gateDialer fails its first call (the threshold failure) and blocks later dials until
// release is called, letting a test hold the probe in flight.
type gateDialer struct {
	real    backendDialer
	calls   atomic.Int64
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGateDialer(real backendDialer) *gateDialer {
	return &gateDialer{real: real, started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateDialer) Dial(ctx context.Context, login Login) (*Conn, error) {
	if g.calls.Add(1) == 1 {
		return nil, errors.New("connection refused")
	}
	g.once.Do(func() { close(g.started) })
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.real.Dial(ctx, login)
}

// If the backend fails again during the ramp, the pool drops straight back into backoff.
func TestRecoveryReopensOnFailureDuringRamp(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(3)
	p, sd := newScriptedPool(t, srv, st)

	for i := 0; i < st.FailureThreshold; i++ {
		_, _ = p.Acquire(context.Background())
	}
	waitForState(t, p, StateBackoff, time.Second)
	sd.setHealthy(true)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.maintain(context.Background())
		if s := p.Stats().BackendState; s == StateRecovering {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got := p.Stats().BackendState; got != StateRecovering {
		t.Fatalf("state = %q, want recovering", got)
	}

	// Backend flaps down again. The probe connection is still healthy and reusable, so
	// consume it first; the next dial must then fail and reopen the window immediately,
	// without waiting for another full threshold.
	sd.setHealthy(false)
	probeConn, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("reusing the healthy probe connection: %v", err)
	}
	p.Destroy(probeConn)
	if _, err := p.Acquire(context.Background()); err == nil {
		t.Fatal("expected the ramp dial to fail")
	}
	if got := p.Stats().BackendState; got != StateBackoff {
		t.Fatalf("state = %q, want backoff after a ramp failure", got)
	}
	// And clients fail fast again instead of being allowed to dial.
	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("err = %v, want ErrBackendUnavailable", err)
	}
}

// Closing the pool while a probe is dialing must not leak the probe connection or its read loop.
func TestCloseDuringProbeDoesNotLeak(t *testing.T) {
	srv := newFakeServer(t)
	st := recoverySettings(1)
	st.FailureThreshold = 1
	gd := newGateDialer(srv.dialer(t)())
	p := newPool(Key{User: "u", Database: "db"}, st, Login{User: "u"}, func() backendDialer { return gd })

	// One failure opens the window; the first probe then blocks inside the gate dialer.
	if _, err := p.Acquire(context.Background()); err == nil {
		t.Fatal("expected dial failure")
	}
	waitForState(t, p, StateBackoff, time.Second)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && p.Stats().BackendState != StateProbing {
		p.maintain(context.Background())
		time.Sleep(2 * time.Millisecond)
	}
	if p.Stats().BackendState != StateProbing {
		t.Fatalf("state = %q, want probing", p.Stats().BackendState)
	}
	// Wait until the probe goroutine is blocked inside the gate dialer.
	select {
	case <-gd.started:
	case <-time.After(time.Second):
		t.Fatal("probe dial never started")
	}

	p.close()
	close(gd.release)

	// The probe must finish and leave no connection behind.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.open.Load() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if srv.open.Load() != 0 {
		t.Fatalf("probe connection leaked after pool close: %d open", srv.open.Load())
	}
}
