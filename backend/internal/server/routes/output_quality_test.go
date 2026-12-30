//go:build unit

package routes

import (
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOutputQualityAccess(t *testing.T) {
	for role, want := range map[string]int{"": 401, "user": 403, "admin": 503} {
		r := gin.New()
		h := policyHandlers()
		r.Use(func(c *gin.Context) {
			if role != "" {
				c.Set(string(middleware.ContextKeyUserRole), role)
			}
		})
		registerUsageRoutes(r.Group("/admin"), h)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/admin/usage/output-quality", nil))
		require.Equal(t, want, w.Code)
		require.NotContains(t, w.Body.String(), "api_key_id")
	}
}

func TestOutputQualityKeyPolicy(t *testing.T) {
	const path = "/api/v1/admin/usage/output-quality"
	require.False(t, adminaccess.RouteAllowed(adminaccess.Policy{GlobalPermissions: []string{"usage.read"}}, "GET", path))
	require.True(t, adminaccess.RouteAllowed(adminaccess.Policy{FullAccess: true}, "GET", path))
}
