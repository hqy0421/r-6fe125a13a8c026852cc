package pool

import (
	"context"
	"log/slog"
	"time"

	"github.com/sanjeepan23/pgmux/internal/metrics"
)

// Backend states that a pool reports through the admin API.
const (
	// StateHealthy: the backend answered the last connection attempt.
	StateHealthy = "healthy"
	// StateBackoff: the backend failed several connection attempts in a row. No
	// client dials leave the pool; probes wait until the next backoff delay ends.
	StateBackoff = "backoff"
	// StateProbing: a restricted probe dial is in flight. It is the only dial allowed.
	StateProbing = "probing"
	// StateRecovering: the probe worked. Client dials reopen, but the effective
	// pool cap grows one step at a time until it reaches max_size.
	StateRecovering = "recovering"
)

// recovery tracks the per-backend connection recovery window. The pool mutex guards every field.
type recovery struct {
	state    string
	failures int // consecutive backend connection failures
	// backoff is the delay before the next probe while the backend is down. It doubles
	// after every failed probe, up to settings.BackoffMax.
	backoff time.Duration
	// nextProbe is the earliest time a probe may start in StateBackoff.
	nextProbe time.Time
	// probeInFlight marks StateProbing so that only one probe runs at a time.
	probeInFlight bool
	// cap is the effective MaxSize while StateRecovering. It grows by RecoveryStep every
	// RecoveryInterval. The field is unused in other states.
	cap int
	// nextRamp is when the recovery cap grows again.
	nextRamp time.Time
	// since marks when the pool left StateHealthy, for observability.
	since time.Time
}

func newRecovery() *recovery {
	return &recovery{state: StateHealthy}
}

// enabled reports if the pool uses a recovery window at all.
func (p *Pool) recoveryEnabled() bool {
	return p.settings.FailureThreshold > 0
}

// effectiveMax returns the dial budget right now: the recovery cap, or MaxSize.
func (p *Pool) effectiveMaxLocked() int {
	if p.rec.state == StateRecovering {
		return p.rec.cap
	}
	return p.settings.MaxSize
}

// onDialFailureLocked records a failed client dial. The caller has already decided that the
// failure is a backend failure: pool exhaustion never dials, and canceled clients do not mark
// the backend as lost.
func (p *Pool) onDialFailureLocked(_ context.Context) {
	if !p.recoveryEnabled() {
		return
	}
	p.rec.failures++
	switch p.rec.state {
	case StateRecovering:
		// The backend flapped back down during the ramp: reopen the window immediately.
		p.enterBackoffLocked()
	case StateHealthy:
		if p.rec.failures >= p.settings.FailureThreshold {
			p.enterBackoffLocked()
		}
	}
}

// onDialSuccess resets the failure streak. Client dials only run when the backend is considered
// usable, so a success means the window is over; probes handle the backoff -> recovering edge.
func (p *Pool) onDialSuccessLocked() {
	if !p.recoveryEnabled() {
		return
	}
	p.rec.failures = 0
	if p.rec.state != StateHealthy {
		p.rec.state = StateHealthy
		p.rec.probeInFlight = false
		p.rec.cap = 0
	}
}

// probeDelay returns the wait before the next probe: the exponential backoff, but never
// slower than the configured probe interval. A zero probe interval means "use backoff as is".
func (p *Pool) probeDelay(backoff time.Duration) time.Duration {
	if pi := p.settings.ProbeInterval; pi > 0 && backoff > pi {
		return pi
	}
	return backoff
}

// enterBackoffLocked opens the recovery window: fail fast, evict waiting clients and arm the
// first probe. Existing idle connections stay usable.
func (p *Pool) enterBackoffLocked() {
	now := time.Now()
	p.rec.state = StateBackoff
	p.rec.since = now
	p.rec.backoff = p.settings.BackoffStart
	p.rec.nextProbe = now.Add(p.probeDelay(p.rec.backoff))
	p.rec.probeInFlight = false
	slog.Warn("backend connection recovery window opened",
		"user", p.Key.User, "db", p.Key.Database, "failures", p.rec.failures,
		"backoff", p.rec.backoff)
	metrics.BackendStateTransitions.WithLabelValues(p.Key.User, p.Key.Database, StateBackoff).Inc()
	// Clients in the queue would otherwise burn their query_wait_timeout against a backend
	// that the pool already considers down. Let them fail fast; they may retry.
	p.evictWaitersLocked(ErrBackendUnavailable)
}

// evictWaitersLocked sends err to every queued client and removes its queue entry. The
// waiter error channels have capacity one, so the sends never block.
func (p *Pool) evictWaitersLocked(err error) {
	for e := p.waiters.Front(); e != nil; e = e.Next() {
		w := e.Value.(*waiter)
		w.err <- err
	}
	p.waiters.Init()
}

// maintenanceLocked drives probes and recovery ramp-up. It is called once a second by the manager.
func (p *Pool) maintenanceLocked(now time.Time) {
	if !p.recoveryEnabled() || p.closed {
		return
	}
	switch p.rec.state {
	case StateBackoff:
		if !p.rec.probeInFlight && !now.Before(p.rec.nextProbe) {
			p.startProbeLocked()
		}
	case StateProbing:
		// The probe goroutine owns the next transition.
	case StateRecovering:
		if p.rec.cap >= p.settings.MaxSize {
			p.rec.state = StateHealthy
			p.rec.cap = 0
			p.dispatchLocked()
			return
		}
		if !now.Before(p.rec.nextRamp) {
			p.rec.cap = min(p.rec.cap+p.settings.RecoveryStep, p.settings.MaxSize)
			p.rec.nextRamp = now.Add(p.settings.RecoveryInterval)
			if p.rec.cap >= p.settings.MaxSize {
				p.rec.state = StateHealthy
				p.rec.cap = 0
				slog.Info("backend connection recovery window closed",
					"user", p.Key.User, "db", p.Key.Database)
				metrics.BackendStateTransitions.WithLabelValues(p.Key.User, p.Key.Database, StateHealthy).Inc()
			}
			p.dispatchLocked()
		}
	}
}

// startProbeLocked launches the one restricted dial allowed during the window. Probes run on
// their own background context so a client disconnect can never cancel them, and warm-up dials
// are suppressed while a probe is in flight.
func (p *Pool) startProbeLocked() {
	p.rec.state = StateProbing
	p.rec.probeInFlight = true
	p.rec.since = time.Now()
	metrics.BackendStateTransitions.WithLabelValues(p.Key.User, p.Key.Database, StateProbing).Inc()
	go p.runProbe()
}

func (p *Pool) runProbe() {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	// Probes never reserve total/inUse: only one runs at a time and the recovery window
	// forbids client dials, so open() goes straight to the dialer without pool accounting.
	c, _, err := p.open(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rec.probeInFlight = false
	if err != nil {
		if p.closed {
			return
		}
		metrics.ErrorsTotal.WithLabelValues(metrics.ErrServerConnect).Inc()
		// Double the backoff, capped at BackoffMax, and schedule another attempt. The probe
		// interval keeps an upper bound on how long the backend goes untested.
		p.rec.backoff = min(p.rec.backoff*2, p.settings.BackoffMax)
		p.rec.state = StateBackoff
		p.rec.nextProbe = time.Now().Add(p.probeDelay(p.rec.backoff))
		slog.Debug("backend probe failed",
			"user", p.Key.User, "db", p.Key.Database, "backoff", p.rec.backoff, "err", err)
		return
	}
	// The pool closed while the probe dial was in flight: do not keep the connection
	// or its read loop alive.
	if p.closed {
		c.Close()
		return
	}
	metrics.ServerConnectionsTotal.Inc()
	p.dialedOK = true
	if p.params == nil {
		p.params = c.Params()
	}
	// The probe worked. Keep the connection for clients and reopen the pool gradually.
	p.rec.failures = 0
	p.rec.state = StateRecovering
	p.rec.cap = min(p.settings.RecoveryStep, p.settings.MaxSize)
	p.rec.nextRamp = time.Now().Add(p.settings.RecoveryInterval)
	p.rec.since = time.Now()
	metrics.BackendStateTransitions.WithLabelValues(p.Key.User, p.Key.Database, StateRecovering).Inc()
	slog.Info("backend probe succeeded, recovering client capacity",
		"user", p.Key.User, "db", p.Key.Database, "cap", p.rec.cap)
	// The probe connection now joins the pool: count it and park it as idle for dispatch.
	p.total++
	c.lastUsed = time.Now()
	p.idle = append(p.idle, c)
	p.dispatchLocked()
}

// probeTimeout bounds a single probe independently of client deadlines. It is deliberately
// short: a hanging probe should not delay the next backoff round.
const probeTimeout = 10 * time.Second
