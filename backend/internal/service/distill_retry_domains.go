package service

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"golang.org/x/net/idna"
)

// DistillRetryDomains belongs to one handler invocation. It records only actual
// accepted switches, including reselecting after a pre-send rejection.
// Candidates merely inspected by the scheduler are ignored. No URLs or
// credentials are added to logs, Redis, affinity or the billing identity.
type DistillRetryDomains struct {
	hosts []string
}

type distillRetryHostsKey struct{}

func (h *DistillRetryDomains) Remember(a *Account) {
	if !config.DistillBuild {
		return
	}
	if host := distillUpstreamHost(a); host != "" && !slices.Contains(h.hosts, host) {
		h.hosts = append(h.hosts, host)
	}
}

func (h DistillRetryDomains) SelectionContext(ctx context.Context) context.Context {
	if !config.DistillBuild || len(h.hosts) == 0 {
		return ctx
	}
	return context.WithValue(ctx, distillRetryHostsKey{}, h.hosts)
}

// Match the upstream hostname, irrespective of scheme, path, port or trailing
// dot. Distinct subdomains remain separate; no DNS query is necessary.
func distillUpstreamHost(a *Account) string {
	if a == nil {
		return ""
	}
	if a.gatewayProtocolSource != nil {
		a = a.gatewayProtocolSource
	}
	var raw string
	switch {
	case a.IsGateway():
		raw = a.GetCredential("base_url")
	case a.IsOpenAIOAuthLike():
		if a.IsSIWCEnabled() {
			raw = openaiPlatformAPIURL
		} else {
			raw = chatgptCodexURL
		}
	case a.IsOpenAI():
		raw = a.GetOpenAIBaseURL()
	default:
		return ""
	}
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return ""
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" {
		return ""
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	ascii, err := idna.Lookup.ToASCII(host)
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSuffix(ascii, "."))
}

// The second scheduler pass receives the original exclusion set. The
// first pass only restricts it further and cannot resurrect a failed account.
func distillDomainExclusions(accounts []Account, excluded map[int64]struct{}, hosts []string) (map[int64]struct{}, bool) {
	if len(hosts) == 0 || len(excluded) == 0 {
		return nil, false
	}
	var mask map[int64]struct{}
	different := false
	for i := range accounts {
		a := &accounts[i]
		if _, failed := excluded[a.ID]; failed {
			continue
		}
		host := distillUpstreamHost(a)
		if host != "" && !slices.Contains(hosts, host) {
			different = true
			continue
		}
		if mask == nil {
			mask = cloneExcludedAccountIDs(excluded)
		}
		mask[a.ID] = struct{}{}
	}
	if !different || mask == nil {
		return nil, false
	}
	return mask, true
}

func (s *OpenAIGatewayService) distillAlternateDomains(ctx context.Context, groupID *int64, platform, previousID string, excluded map[int64]struct{}) (map[int64]struct{}, bool) {
	if !config.DistillBuild || len(excluded) == 0 || groupID == nil || *groupID <= 0 || previousID != "" || ctx == nil || ctx.Err() != nil || NormalizeOpenAICompatiblePlatform(platform) != PlatformOpenAI {
		return nil, false
	}
	hosts, _ := ctx.Value(distillRetryHostsKey{}).([]string)
	if len(hosts) == 0 || isControlledExperiment(ctx) || OpenAIAgentRecoveryNoReplay(ctx) || OpenAIAgentToolResultContinuation(ctx) || codexWSAnchorFromContext(ctx) != nil {
		return nil, false
	}
	if owner, _ := ctx.Value(deepseekFileAccountKey{}).(int64); owner != 0 {
		return nil, false
	}
	// Only a real retry needs the extra read. A failed preference lookup
	// falls back to normal selection with all original restrictions intact.
	read, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	candidates, err := s.listSchedulableAccounts(read, groupID, PlatformOpenAI)
	if err != nil || read.Err() != nil {
		return nil, false
	}
	return distillDomainExclusions(candidates, excluded, hosts)
}

func distillMayRelaxDomain(ctx context.Context, selection *AccountSelectionResult, err error) bool {
	if ctx.Err() != nil || (selection != nil && (selection.Acquired || selection.ReleaseFunc != nil || selection.stickySessionHit)) {
		return false
	}
	if err != nil {
		return errors.Is(err, ErrNoAvailableAccounts) || errors.Is(err, ErrNoAvailableCompactAccounts) || errors.Is(err, ErrOpenAIRPMExhausted) || errors.Is(err, ErrPriorityLatencyUnavailable)
	}
	// An idle same-host account is preferable to waiting for a saturated host.
	// Keep pinned selections, and never release an acquired slot speculatively.
	return selection == nil || selection.Account == nil || selection.WaitPlan != nil
}
