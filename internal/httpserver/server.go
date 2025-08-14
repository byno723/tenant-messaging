package httpserver

import (
	"context"
	"embed"
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/example/multi-tenant-messaging-go/internal/storage"
	"github.com/example/multi-tenant-messaging-go/internal/tenant"
)

var swaggerFS embed.FS

type Server struct {
	engine *gin.Engine
	tenants *tenant.Manager
	store *storage.Store
	jwtSecret []byte
}

func New(tenants *tenant.Manager, store *storage.Store, jwtSecret string) *Server {
	r := gin.Default()
	s := &Server{engine: r, tenants: tenants, store: store, jwtSecret: []byte(jwtSecret)}
	s.routes()
	return s
}

func (s *Server) routes() {
	r := s.engine
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"ok": true}) })
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/swagger/doc.yaml", func(c *gin.Context) {
		b, _ := swaggerFS.ReadFile("openapi.yaml")
		c.Data(200, "application/yaml", b)
	})

	api := r.Group("/")
	api.Use(s.authMiddleware())

	api.POST("/tenants", s.createTenant)
	api.DELETE("/tenants/:id", s.deleteTenant)
	api.PUT("/tenants/:id/config/concurrency", s.updateConcurrency)
	api.GET("/messages", s.listMessages)
}

func (s *Server) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		auth := c.GetHeader("Authorization")
		if len(auth) < 8 || auth[:7] != "Bearer " {
			c.AbortWithStatusJSON(401, gin.H{"error": "missing bearer"})
			return
		}
		tokenStr := auth[7:]
		token, err := jwt.Parse(tokenStr, func(t *jwt.Token) (interface{}, error) {
			return s.jwtSecret, nil
		})
		if err != nil || !token.Valid {
			c.AbortWithStatusJSON(401, gin.H{"error": "invalid token"})
			return
		}
		c.Next()
	}
}

type createTenantReq struct {
	ID string `json:"id"`
}

func (s *Server) createTenant(c *gin.Context) {
	var req createTenantReq
	if err := c.ShouldBindJSON(&req); err != nil || req.ID == "" {
		c.JSON(400, gin.H{"error": "id required"})
		return
	}
	ctx, cancel := context.WithTimeout(c, 10*time.Second)
	defer cancel()
	if err := s.tenants.CreateTenant(ctx, req.ID); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(201, gin.H{"id": req.ID, "queue": "tenant_"+req.ID+"_queue"})
}

func (s *Server) deleteTenant(c *gin.Context) {
	id := c.Param("id")
	ctx, cancel := context.WithTimeout(c, 10*time.Second)
	defer cancel()
	if err := s.tenants.DeleteTenant(ctx, id); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.Status(204)
}

type workersReq struct {
	Workers int `json:"workers"`
}

func (s *Server) updateConcurrency(c *gin.Context) {
	id := c.Param("id")
	var req workersReq
	if err := c.ShouldBindJSON(&req); err != nil || req.Workers < 1 {
		c.JSON(400, gin.H{"error": "workers >= 1 required"})
		return
	}
	if err := s.tenants.SetWorkers(id, req.Workers); err != nil {
		c.JSON(404, gin.H{"error": err.Error()})
		return
	}
	c.Status(204)
}

func (s *Server) listMessages(c *gin.Context) {
	tenantID := c.Query("tenant_id")
	cursor := c.Query("cursor")
	if tenantID == "" {
		c.JSON(400, gin.H{"error": "tenant_id required"})
		return
	}
	page, err := s.store.ListMessages(c, tenantID, cursor, 50)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	// payload is []byte; present as raw JSON for demo
	type outMsg struct {
		ID string `json:"id"`
		TenantID string `json:"tenant_id"`
		Payload json.RawMessage `json:"payload"`
		CreatedAt time.Time `json:"created_at"`
	}
	out := make([]outMsg, 0, len(page.Data))
	for _, m := range page.Data {
		out = append(out, outMsg{ID: m.ID, TenantID: m.TenantID, Payload: m.Payload, CreatedAt: m.CreatedAt})
	}
	c.JSON(200, gin.H{"data": out, "next_cursor": page.NextCursor})
}

func (s *Server) Handler() http.Handler { return s.engine }
