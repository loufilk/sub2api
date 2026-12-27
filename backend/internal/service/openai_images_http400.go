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
type image400PolicyKey struct{}
type image400CandidateKey struct{}
type image400TargetKey struct{}
type image400Plan struct {
	from, to, baseURL string
	accountID         int64
}

func (s *OpenAIGatewayService) WithImage400Policy(ctx context.Context, key *APIKey, model string) context.Context {
	if s == nil || s.cfg == nil || key == nil || key.GroupID == nil || key.Group == nil {
		return ctx
	}
	cfg := s.cfg.Gateway.ImageHTTP400Fallback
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
		return context.WithValue(ctx, image400PolicyKey{}, &image400Plan{from: r.From, to: r.To, accountID: cfg.AccountID, baseURL: strings.TrimRight(cfg.BaseURL, "/")})
	}
	return ctx
}

// ImageHTTP400Retry is returned before the rejected attempt sends any body to
// the client. Unwrap preserves the upstream error for auditing.
type ImageHTTP400Retry struct {
	plan     *image400Plan
	Original *OpenAIImagesUpstreamError
}

func (r *ImageHTTP400Retry) Error() string    { return r.Original.Error() }
func (r *ImageHTTP400Retry) Unwrap() error    { return r.Original }
func (r *ImageHTTP400Retry) Model() string    { return r.plan.to }
func (r *ImageHTTP400Retry) AccountID() int64 { return r.plan.accountID }
func (r *ImageHTTP400Retry) WriteOriginal(c *gin.Context) {
	writeOpenAIImagesUpstreamErrorResponse(c, r.Original)
}

func (r *ImageHTTP400Retry) ForTarget(ctx context.Context) context.Context {
	// Narrow the original account scope, which was checked by WithImage400Policy.
	ctx = context.WithValue(ctx, apiKeyAccountConstraintKey{}, []int64{r.plan.accountID})
	return context.WithValue(ctx, image400TargetKey{}, r.plan)
}
func (p *image400Plan) matches(a *Account, model string) bool {
	return a != nil && a.ID == p.accountID && a.Platform == PlatformOpenAI && a.Type == AccountTypeAPIKey &&
		strings.TrimRight(a.GetOpenAIBaseURL(), "/") == p.baseURL && model == p.to && a.GetMappedModel(model) == model
}
func (r *ImageHTTP400Retry) Matches(a *Account) bool { return r.plan.matches(a, r.plan.to) }

// This path only inspects an actual HTTP response from Codex. A local 400,
// an error event in a 200 stream or a rejection by the API-key supplier
// cannot trigger a switch.
func (s *OpenAIGatewayService) image400Candidate(ctx context.Context, c *gin.Context, account *Account, model string, resp *http.Response, body []byte) *image400Plan {
	if resp.StatusCode != http.StatusBadRequest || account == nil || !account.IsOpenAIOAuthLike() ||
		c == nil || c.Request == nil || c.Request.Context().Err() != nil ||
		ctx.Value(image400TargetKey{}) != nil || OpenAIImagesJSONKeepaliveAdjustedWrittenSize(c) >= 0 {
		return nil
	}
	p, _ := ctx.Value(image400PolicyKey{}).(*image400Plan)
	if p == nil || p.from != model || account.ID == p.accountID || !apiKeyAllowsAccountID(ctx, p.accountID) {
		return nil
	}
	if isOpenAIUpstreamSessionBlocked(body) {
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
