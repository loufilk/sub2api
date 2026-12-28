package service

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// Short transient throttles must survive a scheduler snapshot without a DB
// reset time. They are local to the worker, separate from quota and permanent
// scheduling decisions. Only rejected accounts acquire an entry.
type oauthThrottle struct {
	states sync.Map // account ID -> immutable *oauthThrottleState
}

type oauthThrottleState struct {
	until     time.Time
	rampUntil time.Time
	level     int
	probe     bool
}

type oauthThrottleApplied struct{}

var oauthThrottleDelays = [...]time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second}

const (
	oauthRecoveryInterval = 500 * time.Millisecond
	oauthRecoveryRamp     = 3 * time.Second
)

func throttleOAuthAccount(a *Account) bool {
	return config.DistillBuild && a != nil && a.ID > 0 && a.IsOpenAIOAuth() && !a.IsShadow() && a.AuthConnectionID == "" && !a.IsSIWCEnabled()
}

// Keep the existing retryable flow for configurations allowing same-account
// retries. Only real, transient upstream 429s on the public gateway enter here.
// Explicit quota resets and account-specific rules keep their normal handling.
func (s *OpenAIGatewayService) applyOAuthThrottle(ctx context.Context, a *Account, h http.Header, body []byte) bool {
	if s == nil || !throttleOAuthAccount(a) {
		return false
	}
	budget := gateway429From(ctx)
	if budget == nil || budget.settings == nil {
		return false
	}
	disposition, _ := classifyOpenAIOAuth429(h, body)
	if disposition != openAIOAuth429Transient {
		return false
	}
	cfg := budget.settings.gateway429Policy(ctx)
	if !cfg.Enabled || cfg.RetryCount != 0 {
		return false
	}
	hint, _ := parseUpstreamRetryAfterDelay(h, body)
	s.recordOpenAIOAuth429()
	s.openaiOAuth429RetryStartedAt.Delete(a.ID)
	now := time.Now()
	if next, changed := s.oauthThrottle.reject(a.ID, now, hint); changed {
		slog.Warn("distill_oauth_throttled", "account_id", a.ID, "level", next.level+1, "delay_ms", next.until.Sub(now).Milliseconds())
	}
	return true
}

// Parallel failures during the same pause count once. A newly advertised
// provider deadline may extend, but never shorten, the pause.
func (g *oauthThrottle) reject(id int64, now time.Time, hint time.Duration) (*oauthThrottleState, bool) {
	for {
		old, found := g.states.Load(id)
		next := &oauthThrottleState{}
		if found {
			prev := old.(*oauthThrottleState)
			if !prev.probe && prev.rampUntil.IsZero() && now.Before(prev.until) {
				if !now.Add(hint).After(prev.until) {
					return prev, false
				}
				next.level = prev.level
				next.until = now.Add(hint)
			} else if prev.rampUntil.IsZero() || now.Before(prev.rampUntil) {
				next.level = min(prev.level+1, len(oauthThrottleDelays)-1)
			}
		}
		if next.until.IsZero() {
			delay := oauthThrottleDelays[next.level]
			if hint > delay {
				delay = hint
			}
			next.until = now.Add(delay)
		}
		if !found {
			if _, loaded := g.states.LoadOrStore(id, next); !loaded {
				return next, true
			}
		} else if g.states.CompareAndSwap(id, old, next) {
			return next, true
		}
	}
}

func (g *oauthThrottle) blocked(a *Account, now time.Time) bool {
	if !throttleOAuthAccount(a) {
		return false
	}
	v, ok := g.states.Load(a.ID)
	if !ok {
		return false
	}
	state := v.(*oauthThrottleState)
	return state.probe || now.Before(state.until)
}

// Candidate checks do not consume a probe. Claim one at the last dispatch
// boundary. A successful probe is followed by a short paced recovery.
func (g *oauthThrottle) admit(id int64, now time.Time) (*oauthThrottleState, bool) {
	for {
		v, ok := g.states.Load(id)
		if !ok {
			return nil, true
		}
		current := v.(*oauthThrottleState)
		if current.probe || now.Before(current.until) {
			return nil, false
		}
		if !current.rampUntil.IsZero() {
			if !now.Before(current.rampUntil) {
				if g.states.CompareAndDelete(id, current) {
					return nil, true
				}
				continue
			}
			next := *current
			next.until = minTimeOAuthThrottle(now.Add(oauthRecoveryInterval), current.rampUntil)
			if g.states.CompareAndSwap(id, current, &next) {
				return nil, true
			}
			continue
		}
		probe := &oauthThrottleState{level: current.level, probe: true}
		if g.states.CompareAndSwap(id, current, probe) {
			return probe, true
		}
	}
}

func minTimeOAuthThrottle(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// A 429 replaces the probe before finish runs. A stale success or a
// cancellation cannot clear the newer state, even under concurrent sends.
func (g *oauthThrottle) finish(id int64, probe *oauthThrottleState, success bool, now time.Time) {
	next := &oauthThrottleState{until: now.Add(oauthThrottleDelays[0]), level: probe.level}
	if success {
		next.until = now.Add(oauthRecoveryInterval)
		next.rampUntil = now.Add(oauthRecoveryRamp)
	}
	if g.states.CompareAndSwap(id, probe, next) && success {
		slog.Info("distill_oauth_recovering", "account_id", id, "level", probe.level+1)
	}
}
