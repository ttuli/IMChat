package model

import "time"

// Sticker 每份实际上传的文件以 SHA-256 唯一标识。
type Sticker struct {
	ID        string `gorm:"column:id;type:char(64);primaryKey"`
	Format    string `gorm:"type:varchar(8);not null"`
	Size      uint32 `gorm:"not null"`
	Width     uint32 `gorm:"not null"`
	Height    uint32 `gorm:"not null"`
	CreatedAt time.Time
}

func (Sticker) TableName() string { return "sticker" }

// StickerOriginal 不同的原图可以压成相同的表情，原图索引独立于用户收藏和压缩参数。
type StickerOriginal struct {
	OriginalMD5 string `gorm:"column:original_md5;type:char(32);primaryKey"`
	StickerID   string `gorm:"column:sticker_id;type:char(64);not null;index"`
}

func (StickerOriginal) TableName() string { return "sticker_original" }

// UserSticker 移除收藏只删除此关系。保留原资源供历史消息和转发使用。
type UserSticker struct {
	UserID    uint64 `gorm:"primaryKey;autoIncrement:false"`
	StickerID string `gorm:"type:char(64);primaryKey"`
	Position  uint32 `gorm:"not null"`
	CreatedAt time.Time
}

func (UserSticker) TableName() string { return "user_sticker" }
