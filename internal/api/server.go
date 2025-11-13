package api

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"

	"github.com/example/rtc-platform/internal/dao"
	"github.com/example/rtc-platform/internal/messaging"
	"github.com/example/rtc-platform/internal/models"
	"github.com/example/rtc-platform/internal/realtime"
	"github.com/example/rtc-platform/internal/signaling"
)

// Server wires HTTP handlers, WebSockets, Kafka, and storage.
type Server struct {
	engine    *gin.Engine
	repo      *dao.Repository
	hub       *realtime.Hub
	stream    *messaging.Stream
	signaling *signaling.Service
}

// NewServer configures routes and shared services.
func NewServer(repo *dao.Repository, hub *realtime.Hub, stream *messaging.Stream, signaling *signaling.Service) *Server {
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(gin.Logger())
	r.Use(cors.New(cors.Config{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowHeaders: []string{"Authorization", "Content-Type"},
	}))

	s := &Server{
		engine:    r,
		repo:      repo,
		hub:       hub,
		stream:    stream,
		signaling: signaling,
	}

	registerRoutes(r, s)
	hub.Attach(r)

	return s
}

// Engine exposes the underlying Gin router.
func (s *Server) Engine() *gin.Engine {
	return s.engine
}

func registerRoutes(r *gin.Engine, s *Server) {
	r.GET("/healthz", s.health)

	api := r.Group("/api/v1")
	{
		api.POST("/users", s.createUser)
		api.GET("/users/:id", s.getUser)

		api.POST("/groups", s.createGroup)
		api.POST("/groups/:id/join", s.joinGroup)

		api.POST("/messages", s.publishMessage)

		api.POST("/signaling/offer", s.handleOffer)
	}
}

func (s *Server) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "ts": time.Now().UTC()})
}

func (s *Server) createUser(c *gin.Context) {
	var req userRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	user := &models.User{Handle: req.Handle, Display: req.Display, AvatarURL: req.AvatarURL}
	if err := s.repo.CreateUser(c.Request.Context(), user); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, user)
}

func (s *Server) getUser(c *gin.Context) {
	id := c.Param("id")
	user, err := s.repo.GetUser(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
		return
	}
	c.JSON(http.StatusOK, user)
}

func (s *Server) createGroup(c *gin.Context) {
	var req groupRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	group := &models.Group{Name: req.Name}
	if err := s.repo.CreateGroup(c.Request.Context(), group); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, group)
}

func (s *Server) joinGroup(c *gin.Context) {
	groupID := c.Param("id")
	var req joinRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	membership := &models.Membership{UserID: req.UserID, GroupID: groupID}
	if err := s.repo.AddMembership(c.Request.Context(), membership); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) publishMessage(c *gin.Context) {
	var req messageRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	message := &models.Message{
		SenderID:  req.SenderID,
		GroupID:   req.GroupID,
		Body:      req.Body,
		CreatedAt: time.Now().UTC(),
	}

	if err := s.repo.CreateMessage(c.Request.Context(), message); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.stream.PublishMessage(ctx, message); err != nil {
			// fallback to direct broadcast to keep low latency
			s.hub.BroadcastMessage(realtime.Envelope{
				Type:    "message",
				UserID:  message.SenderID,
				GroupID: message.GroupID,
				Payload: message,
			})
		}
	}()

	c.JSON(http.StatusAccepted, gin.H{"messageId": message.ID})
}

func (s *Server) handleOffer(c *gin.Context) {
	var req signaling.OfferRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	answer, err := s.signaling.HandleOffer(c.Request.Context(), req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, answer)
}

// request payloads

type userRequest struct {
	Handle    string `json:"handle" binding:"required"`
	Display   string `json:"display" binding:"required"`
	AvatarURL string `json:"avatarUrl"`
}

type groupRequest struct {
	Name string `json:"name" binding:"required"`
}

type joinRequest struct {
	UserID string `json:"userId" binding:"required"`
}

type messageRequest struct {
	SenderID string `json:"senderId" binding:"required"`
	GroupID  string `json:"groupId" binding:"required"`
	Body     string `json:"body" binding:"required"`
}
