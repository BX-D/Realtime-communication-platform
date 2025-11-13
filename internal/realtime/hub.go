package realtime

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// Envelope is the standardized payload exchanged over WebSockets.
type Envelope struct {
	Type    string      `json:"type"`
	UserID  string      `json:"userId"`
	GroupID string      `json:"groupId"`
	Payload interface{} `json:"payload"`
}

// Hub multiplexes websocket clients and broadcasts events.
type Hub struct {
	clients    map[string]*Client
	register   chan *Client
	unregister chan *Client
	broadcast  chan []byte
}

// NewHub builds and starts a hub instance.
func NewHub() *Hub {
	h := &Hub{
		clients:    make(map[string]*Client),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan []byte, 1024),
	}
	go h.run()
	return h
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			log.Printf("client %s connected", client.userID)
			h.clients[client.userID] = client
		case client := <-h.unregister:
			if _, ok := h.clients[client.userID]; ok {
				delete(h.clients, client.userID)
				close(client.send)
				log.Printf("client %s disconnected", client.userID)
			}
		case message := <-h.broadcast:
			for _, client := range h.clients {
				select {
				case client.send <- message:
				default:
					close(client.send)
					delete(h.clients, client.userID)
				}
			}
		}
	}
}

// BroadcastMessage marshals and sends to all clients.
func (h *Hub) BroadcastMessage(envelope Envelope) {
	payload, err := json.Marshal(envelope)
	if err != nil {
		log.Printf("broadcast marshal error: %v", err)
		return
	}
	h.broadcast <- payload
}

// SendToUser pushes a payload to a single recipient.
func (h *Hub) SendToUser(userID string, envelope Envelope) {
	payload, err := json.Marshal(envelope)
	if err != nil {
		return
	}
	if client, ok := h.clients[userID]; ok {
		select {
		case client.send <- payload:
		default:
			log.Printf("client %s channel full", userID)
		}
	}
}

// Attach upgrades HTTP requests to WebSockets and registers clients.
func (h *Hub) Attach(router *gin.Engine) {
	router.GET("/ws", func(c *gin.Context) {
		userID := c.Query("userId")
		if userID == "" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}

		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			log.Printf("websocket upgrade: %v", err)
			return
		}

		client := &Client{
			hub:    h,
			conn:   conn,
			userID: userID,
			send:   make(chan []byte, 256),
		}

		h.register <- client

		go client.writePump()
		client.readPump()
	})
}

// Client is a connected websocket participant.
type Client struct {
	hub    *Hub
	conn   *websocket.Conn
	send   chan []byte
	userID string
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		_ = c.conn.Close()
	}()
	c.conn.SetReadLimit(64 * 1024)
	_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	})
	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("read error: %v", err)
			}
			break
		}
		c.hub.broadcast <- message
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(30 * time.Second)
	defer func() {
		ticker.Stop()
		_ = c.conn.Close()
	}()
	for {
		select {
		case message, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			if _, err := w.Write(message); err != nil {
				return
			}
			if err := w.Close(); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// SendSystemNotice pushes status events to all connected clients.
func (h *Hub) SendSystemNotice(ctx context.Context, message string) {
	env := Envelope{Type: "system", Payload: gin.H{"message": message, "ts": time.Now().UTC()}, UserID: "system"}
	select {
	case <-ctx.Done():
		return
	case h.broadcast <- mustJSON(env):
	}
}

func mustJSON(envelope Envelope) []byte {
	payload, err := json.Marshal(envelope)
	if err != nil {
		return []byte("{}")
	}
	return payload
}
