package dao

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/example/rtc-platform/internal/cache"
	"github.com/example/rtc-platform/internal/models"
	"gorm.io/gorm"
)

const (
	userCachePrefix  = "user:"
	groupCachePrefix = "group:"
	cacheTTL         = 5 * time.Minute
)

// Repository bundles data access for persistence and caching.
type Repository struct {
	db    *gorm.DB
	cache *cache.Cache
}

func NewRepository(db *gorm.DB, cache *cache.Cache) *Repository {
	return &Repository{db: db, cache: cache}
}

func (r *Repository) CreateUser(ctx context.Context, user *models.User) error {
	if err := r.db.WithContext(ctx).Create(user).Error; err != nil {
		return err
	}
	return r.cachePayload(ctx, userCacheKey(user.ID), user)
}

func (r *Repository) GetUser(ctx context.Context, id string) (*models.User, error) {
	if cached, err := r.fetchCached(ctx, userCacheKey(id), &models.User{}); err == nil {
		return cached.(*models.User), nil
	}

	var user models.User
	if err := r.db.WithContext(ctx).First(&user, "id = ?", id).Error; err != nil {
		return nil, err
	}
	_ = r.cachePayload(ctx, userCacheKey(id), &user)
	return &user, nil
}

func (r *Repository) CreateGroup(ctx context.Context, group *models.Group) error {
	if err := r.db.WithContext(ctx).Create(group).Error; err != nil {
		return err
	}
	return r.cachePayload(ctx, groupCacheKey(group.ID), group)
}

func (r *Repository) GetGroup(ctx context.Context, id string) (*models.Group, error) {
	if cached, err := r.fetchCached(ctx, groupCacheKey(id), &models.Group{}); err == nil {
		return cached.(*models.Group), nil
	}

	var group models.Group
	if err := r.db.WithContext(ctx).First(&group, "id = ?", id).Error; err != nil {
		return nil, err
	}
	_ = r.cachePayload(ctx, groupCacheKey(id), &group)
	return &group, nil
}

func (r *Repository) AddMembership(ctx context.Context, membership *models.Membership) error {
	return r.db.WithContext(ctx).Create(membership).Error
}

func (r *Repository) CreateMessage(ctx context.Context, message *models.Message) error {
	return r.db.WithContext(ctx).Create(message).Error
}

func (r *Repository) CreateCallSession(ctx context.Context, session *models.CallSession) error {
	return r.db.WithContext(ctx).Create(session).Error
}

func (r *Repository) cachePayload(ctx context.Context, key string, payload any) error {
	bytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return r.cache.Store(ctx, key, bytes, cacheTTL)
}

func (r *Repository) fetchCached(ctx context.Context, key string, v any) (any, error) {
	raw, err := r.cache.Fetch(ctx, key)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(raw), v); err != nil {
		return nil, err
	}
	return v, nil
}

func userCacheKey(id string) string {
	return fmt.Sprintf("%s%s", userCachePrefix, id)
}

func groupCacheKey(id string) string {
	return fmt.Sprintf("%s%s", groupCachePrefix, id)
}
