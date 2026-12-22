package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
)

const openAIChatParseCacheGinKey = "__openai_chat_parse_cache"

type chatParseEntry struct {
	hash   [32]byte
	length int
	mode   string
	req    apicompat.ChatCompletionsRequest
	seeds  []string
}
type openAIChatParseCache struct{ entries []chatParseEntry }
type chatParseCacheContextKey struct{}

func WithOpenAIChatParseCache(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(chatParseCacheContextKey{}).(*openAIChatParseCache); ok {
		return ctx
	}
	return context.WithValue(ctx, chatParseCacheContextKey{}, &openAIChatParseCache{})
}
func cacheForChatParse(ctx context.Context, c *gin.Context) *openAIChatParseCache {
	if c != nil {
		if v, ok := c.Get(openAIChatParseCacheGinKey); ok {
			if cache, ok := v.(*openAIChatParseCache); ok {
				return cache
			}
		}
		cache := &openAIChatParseCache{}
		c.Set(openAIChatParseCacheGinKey, cache)
		return cache
	}
	if ctx != nil {
		if cache, ok := ctx.Value(chatParseCacheContextKey{}).(*openAIChatParseCache); ok {
			return cache
		}
	}
	return nil
}
func cloneChatCompletionsRequest(in *apicompat.ChatCompletionsRequest) apicompat.ChatCompletionsRequest {
	var out apicompat.ChatCompletionsRequest
	b, _ := json.Marshal(in)
	_ = json.Unmarshal(b, &out)
	return out
}
func cachedChatRequest(ctx context.Context, c *gin.Context, body []byte, mode string) (*apicompat.ChatCompletionsRequest, []string, error) {
	cache := cacheForChatParse(ctx, c)
	if cache == nil {
		var req apicompat.ChatCompletionsRequest
		if err := parseChatRequestForBridge(body, mode, &req); err != nil {
			return nil, nil, err
		}
		return &req, compatBodySeedParts(&req), nil
	}
	hash := sha256.Sum256(body)
	for i := range cache.entries {
		e := &cache.entries[i]
		if e.hash == hash && e.length == len(body) && e.mode == mode {
			req := cloneChatCompletionsRequest(&e.req)
			seeds := append([]string(nil), e.seeds...)
			return &req, seeds, nil
		}
	}
	var req apicompat.ChatCompletionsRequest
	if err := parseChatRequestForBridge(body, mode, &req); err != nil {
		return nil, nil, err
	}
	entry := chatParseEntry{hash: hash, length: len(body), mode: mode, req: cloneChatCompletionsRequest(&req), seeds: compatBodySeedParts(&req)}
	if len(cache.entries) == 4 {
		copy(cache.entries, cache.entries[1:])
		cache.entries = cache.entries[:3]
	}
	cache.entries = append(cache.entries, entry)
	return &req, append([]string(nil), entry.seeds...), nil
}
