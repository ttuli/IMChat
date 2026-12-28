package model

import "time"

// Sticker 每个原图内容哈希对应一个不可变资源。原图与缩略图的对象键由 ID 派生。
type Sticker struct {
	ID        string `gorm:"column:id;type:char(64);primaryKey"`
	Format    string `gorm:"type:varchar(8);not null"`
	Size      uint32 `gorm:"not null"`
	Width     uint32 `gorm:"not null"`
	Height    uint32 `gorm:"not null"`
	CreatedAt time.Time
}

func (Sticker) TableName() string { return "sticker" }

// UserSticker 移除收藏只删除此关系。保留原资源供历史消息和转发使用。
type UserSticker struct {
	UserID    uint64 `gorm:"primaryKey;autoIncrement:false"`
	StickerID string `gorm:"type:char(64);primaryKey"`
	Position  uint32 `gorm:"not null"`
	CreatedAt time.Time
}

func (UserSticker) TableName() string { return "user_sticker" }
