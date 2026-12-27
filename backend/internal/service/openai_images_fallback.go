package service

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
)

// Only the Images handler owns both account selection and the single billing
// settlement. Standalone ForwardImages callers retain their terminal response.
type imageFallbackPolicyKey struct{}
type imageFallbackCandidateKey struct{}
type imageFallbackTargetKey struct{}
type imageFallbackPlan struct {
	from, to, baseURL string
	accountID         int64
}

func (s *OpenAIGatewayService) WithImageFallbackPolicy(ctx context.Context, key *APIKey, model string) context.Context {
	if s == nil || s.cfg == nil || key == nil || key.GroupID == nil || key.Group == nil {
		return ctx
	}
	cfg := s.cfg.Gateway.ImageFallbackConfig()
	if cfg == nil || cfg.GroupID <= 0 || *key.GroupID != cfg.GroupID || key.Group.ID != cfg.GroupID ||
		key.Group.Platform != PlatformOpenAI || !key.Group.AllowImageGeneration || cfg.AccountID <= 0 ||
		strings.TrimSpace(cfg.BaseURL) == "" || !apiKeyAllowsAccountID(ctx, cfg.AccountID) ||
		(len(key.AllowedAccountIDs) > 0 && !slices.Contains(key.AllowedAccountIDs, cfg.AccountID)) {
		return ctx
	}
	for _, r := range cfg.Routes {
		if r.From != model || r.To == r.From || !IsGPTImageGenerationModel(r.From) || !IsGPTImageGenerationModel(r.To) {
			continue
		}
		if !key.Group.ModelAllowlist.Allows(r.From) || !key.Group.ModelAllowlist.Allows(r.To) ||
			UserGroupDeniesModel(key.DeniedModelsInGroup(), r.To) {
			return ctx
		}
		if mapped := key.ModelMapping[r.To]; mapped != "" && mapped != r.To {
			return ctx
		}
		return context.WithValue(ctx, imageFallbackPolicyKey{}, &imageFallbackPlan{from: r.From, to: r.To, accountID: cfg.AccountID, baseURL: strings.TrimRight(cfg.BaseURL, "/")})
	}
	return ctx
}

// ImageFallbackRetry is returned before the rejected attempt sends any body to
// the client. Unwrap preserves the upstream error for auditing.
type ImageFallbackRetry struct {
	plan     *imageFallbackPlan
	Original *OpenAIImagesUpstreamError
}

func (r *ImageFallbackRetry) Error() string    { return r.Original.Error() }
func (r *ImageFallbackRetry) Unwrap() error    { return r.Original }
func (r *ImageFallbackRetry) Model() string    { return r.plan.to }
func (r *ImageFallbackRetry) AccountID() int64 { return r.plan.accountID }
func (r *ImageFallbackRetry) WriteOriginal(c *gin.Context) {
	writeOpenAIImagesUpstreamErrorResponse(c, r.Original)
}

func (r *ImageFallbackRetry) ForTarget(ctx context.Context) context.Context {
	// Narrow the original account scope, which was checked by WithImageFallbackPolicy.
	ctx = context.WithValue(ctx, apiKeyAccountConstraintKey{}, []int64{r.plan.accountID})
	return context.WithValue(ctx, imageFallbackTargetKey{}, r.plan)
}
func (p *imageFallbackPlan) matches(a *Account, model string) bool {
	return a != nil && a.ID == p.accountID && a.Platform == PlatformOpenAI && a.Type == AccountTypeAPIKey &&
		strings.TrimRight(a.GetOpenAIBaseURL(), "/") == p.baseURL && model == p.to && a.GetMappedModel(model) == model
}
func (r *ImageFallbackRetry) Matches(a *Account) bool { return r.plan.matches(a, r.plan.to) }

// This path only inspects an actual HTTP response from Codex. Local errors,
// an error event in a 200 stream or a rejection by the API-key supplier
// cannot trigger a switch.
func (s *OpenAIGatewayService) imageFallbackCandidate(ctx context.Context, c *gin.Context, account *Account, model string, resp *http.Response, body []byte) *imageFallbackPlan {
	if !imageFallbackStatus(resp.StatusCode) || account == nil || !account.IsOpenAIOAuthLike() ||
		c == nil || c.Request == nil || c.Request.Context().Err() != nil ||
		ctx.Value(imageFallbackTargetKey{}) != nil || OpenAIImagesJSONKeepaliveAdjustedWrittenSize(c) >= 0 {
		return nil
	}
	p, _ := ctx.Value(imageFallbackPolicyKey{}).(*imageFallbackPlan)
	if p == nil || p.from != model || account.ID == p.accountID || !apiKeyAllowsAccountID(ctx, p.accountID) {
		return nil
	}
	if !s.imageFallbackEnabled(ctx, model, resp.StatusCode) || isOpenAIUpstreamSessionBlocked(body) {
		return nil
	}
	if hit, _, _ := detectOpenAICyberPolicy(body); hit {
		return nil
	}
	key := getAPIKeyFromContext(c)
	if key == nil || key.GroupID == nil || key.Group == nil || !key.Group.ModelAllowlist.Allows(p.to) ||
		UserGroupDeniesModel(key.DeniedModelsInGroup(), p.to) || s.IsModelRestricted(ctx, *key.GroupID, p.to) {
		return nil
	}
	if mapping, restricted := s.ResolveChannelMappingAndRestrict(ctx, key.GroupID, p.to); restricted || mapping.MappedModel != p.to {
		return nil
	}
	return p
}
