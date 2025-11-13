package models

import "time"

// User represents an authenticated account.
type User struct {
	ID        string    `gorm:"type:uuid;default:gen_random_uuid();primaryKey" json:"id"`
	Handle    string    `gorm:"uniqueIndex" json:"handle"`
	Display   string    `json:"display"`
	AvatarURL string    `json:"avatarUrl"`
	CreatedAt time.Time `json:"createdAt"`
}

// Group represents a chat room or topic.
type Group struct {
	ID        string    `gorm:"type:uuid;default:gen_random_uuid();primaryKey" json:"id"`
	Name      string    `gorm:"uniqueIndex" json:"name"`
	CreatedAt time.Time `json:"createdAt"`
}

// Membership links users to groups.
type Membership struct {
	ID        uint   `gorm:"primaryKey"`
	UserID    string `gorm:"type:uuid;index"`
	GroupID   string `gorm:"type:uuid;index"`
	CreatedAt time.Time
}

// Message persists chat history.
type Message struct {
	ID        string    `gorm:"type:uuid;default:gen_random_uuid();primaryKey" json:"id"`
	SenderID  string    `gorm:"type:uuid;index" json:"senderId"`
	GroupID   string    `gorm:"type:uuid;index" json:"groupId"`
	Body      string    `gorm:"type:text" json:"body"`
	CreatedAt time.Time `json:"createdAt"`
}

// CallSession tracks ongoing WebRTC exchanges.
type CallSession struct {
	ID          string    `gorm:"type:uuid;default:gen_random_uuid();primaryKey" json:"id"`
	CallerID    string    `gorm:"type:uuid;index" json:"callerId"`
	CalleeID    string    `gorm:"type:uuid;index" json:"calleeId"`
	Description string    `gorm:"type:text" json:"description"`
	CreatedAt   time.Time `json:"createdAt"`
}

func AutoMigrateModels() []any {
	return []any{
		&User{},
		&Group{},
		&Membership{},
		&Message{},
		&CallSession{},
	}
}
