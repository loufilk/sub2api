package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
)

// A downstream gateway can report an HTTP/2 failure inside a valid SSE
// response. Tag that signal separately from an actual peer reset on our link.
var errRelayHTTP2 = errors.New("Upstream HTTP/2 stream failed")

func upstreamResponseFailure(message string) error {
	if message == errRelayHTTP2.Error() {
		return fmt.Errorf("upstream response failed: %w", errRelayHTTP2)
	}
	return fmt.Errorf("upstream response failed: %s", message)
}

func isRelayHTTP2Failure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || IsOpenAITurnAdmissionError(err) {
		return false
	}
	if errors.Is(err, errRelayHTTP2) {
		return true
	}
	if code, _, ok := OpenAIUpstreamStreamReadErrorDetails(err); ok {
		return code == OpenAIUpstreamHTTP2StreamErrorCode
	}
	var upstream *UpstreamFailoverError
	if !errors.As(err, &upstream) || upstream.StatusCode != http.StatusBadGateway ||
		upstream.RequestScopedTransient || upstream.Scope == GatewayFailureScopeRequest || upstream.Scope == GatewayFailureScopeProvider || len(upstream.ResponseBody) > 32*1024 {
		return false
	}
	return gjson.GetBytes(upstream.ResponseBody, "error.code").String() == OpenAIUpstreamHTTP2StreamErrorCode ||
		gjson.GetBytes(upstream.ResponseBody, "response.error.code").String() == OpenAIUpstreamHTTP2StreamErrorCode
}

type relayRoute struct {
	account int64
	model   string
}

type relayHealth struct {
	mu     sync.Mutex
	routes map[relayRoute]*relayState
}

type relayState struct {
	inFlight                  int
	incidents                 int
	slow                      int
	firstFailure, lastFailure time.Time
	reducedUntil              time.Time
	reducedLimit              int
	openUntil                 time.Time
	probe                     bool
	backoff                   time.Duration
	lastUse                   time.Time
}

func (r *relayState) unavailable(now time.Time) bool {
	return r.probe || now.Before(r.openUntil) || (now.Before(r.reducedUntil) && r.inFlight >= r.reducedLimit)
}

func relayKey(account *Account, model string) (relayRoute, bool) {
	if account == nil || account.ID <= 0 || (!account.gatewayProtocolsPending() && account.gatewayProtocolSource == nil) {
		return relayRoute{}, false
	}
	model = strings.TrimSpace(model)
	return relayRoute{account.ID, model}, model != "" && len(model) <= 256
}

func (h *relayHealth) unavailable(account *Account, model string, now time.Time) bool {
	key, ok := relayKey(account, model)
	if !ok {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.routes[key]
	return state != nil && state.unavailable(now)
}

// Scheduling is advisory. Claim the one half-open probe immediately before
// dispatch, after all slot waits. Older calls may not heal an open route.
func (h *relayHealth) begin(key relayRoute, now time.Time) (*relayState, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.routes == nil {
		h.routes = make(map[relayRoute]*relayState)
	}
	state := h.routes[key]
	if state == nil {
		if len(h.routes) >= defaultOpenAIProxyStreamCircuitMaxEntries {
			for k, v := range h.routes {
				if v.inFlight == 0 && now.Sub(v.lastUse) > 5*time.Minute && !v.unavailable(now) {
					delete(h.routes, k)
				}
			}
			// At capacity leave a new route untracked. Exhausting observation
			// space must not deny an unrelated model.
			if len(h.routes) >= defaultOpenAIProxyStreamCircuitMaxEntries {
				return &relayState{inFlight: 1}, false
			}
		}
		state = &relayState{}
		h.routes[key] = state
	}
	if state.unavailable(now) {
		return nil, false
	}
	state.probe = !state.openUntil.IsZero()
	state.inFlight++
	state.lastUse = now
	return state, state.probe
}

func (h *relayHealth) finish(key relayRoute, state *relayState, probe bool, settings openAIProxyStreamCircuitSettings, result *OpenAIForwardResult, err error, now time.Time) {
	failure := isRelayHTTP2Failure(err)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.routes[key] != state {
		return
	}
	state.inFlight--
	state.lastUse = now
	defer func() {
		if state.inFlight == 0 && state.openUntil.IsZero() && state.incidents == 0 && state.slow == 0 && !now.Before(state.reducedUntil) {
			delete(h.routes, key)
		}
	}()
	if probe {
		state.probe = false
		if !failure {
			// A canceled or rejected probe supplies no evidence of recovery.
			if err == nil && result != nil && !result.UsageUnavailable {
				*state = relayState{inFlight: state.inFlight, lastUse: now}
			}
			return
		}
	} else if !state.openUntil.IsZero() {
		return
	}
	if !failure {
		if err == nil && result != nil && result.FirstTokenMs != nil {
			if *result.FirstTokenMs > 30000 {
				state.slow++
			} else {
				state.slow = 0
			}
			if state.slow >= 4 {
				state.reduce(now)
				state.slow = 0
			}
		}
		return
	}
	if !probe {
		if !state.lastFailure.IsZero() && now.Sub(state.lastFailure) < settings.collapseInterval {
			return
		}
		if state.incidents == 0 || now.Sub(state.firstFailure) > settings.failureWindow {
			state.firstFailure = now
			state.incidents = 0
		}
		state.lastFailure = now
		state.incidents++
		state.reduce(now)
		if state.incidents < settings.failureThreshold {
			return
		}
	}
	if state.backoff == 0 {
		state.backoff = 15 * time.Second
	} else {
		state.backoff *= 2
	}
	state.backoff = min(settings.quarantineTTL, 2*time.Minute, state.backoff)
	state.openUntil = now.Add(state.backoff)
	state.reducedUntil = time.Time{}
	slog.Warn("gateway HTTP/2 route cooling down", "account_id", key.account, "model", key.model, "delay", state.backoff)
}

func (r *relayState) reduce(now time.Time) {
	if now.Before(r.reducedUntil) {
		return
	}
	r.reducedUntil = now.Add(10 * time.Second)
	r.reducedLimit = max(1, (r.inFlight+1)/2)
}

func (s *OpenAIGatewayService) forwardRelayAttempt(ctx context.Context, account *Account, model string, forward func() (*OpenAIForwardResult, error)) (result *OpenAIForwardResult, err error) {
	if throttleOAuthAccount(account) {
		// Recheck after the account-slot wait. Only one live request can
		// probe a recovering account, even after simultaneous selections.
		probe, allowed := s.oauthThrottle.admit(account.ID, time.Now())
		if !allowed {
			return nil, markOpenAIInitialAdmissionError(denyOpenAITurn("account_runtime_blocked"))
		}
		if probe != nil {
			defer func() {
				ok := ctx.Err() == nil && err == nil && result != nil && !result.UsageUnavailable && result.SucceededForScheduling()
				s.oauthThrottle.finish(account.ID, probe, ok, time.Now())
			}()
		}
	}
	key, ok := relayKey(account, model)
	settings := resolveOpenAIProxyStreamCircuitSettings(s)
	if !ok || settings.disabled {
		return forward()
	}
	state, probe := s.relayHealth.begin(key, time.Now())
	if state == nil {
		return nil, markOpenAIInitialAdmissionError(denyOpenAITurn("model_runtime_blocked"))
	}
	defer func() {
		observed := err
		if ctx.Err() != nil {
			observed = ctx.Err()
		}
		s.relayHealth.finish(key, state, probe, settings, result, observed, time.Now())
	}()
	return forward()
}
