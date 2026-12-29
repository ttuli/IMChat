package dao

import (
	"context"
	"slices"

	"IM2/internal/apps/User/rpc/user"
	"IM2/internal/model"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const maxFavorites = 100

func invalidSticker(msg string) error { return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, msg) }

// 收藏更新用用户行锁串行化。同一账号在其他设备加的表情不会被整份旧列表覆盖。
func (m *UserDAO) UpdateStickers(ctx context.Context, in *user.UpdateStickersRequest) (*sticker.StickerLibrary, error) {
	req := in.GetCommand()
	if in.GetUserId() == 0 || req == nil || (req.Action != sticker.StickerAction_LIST && req.Action != sticker.StickerAction_LOOKUP && !message.ValidCustomStickerID(req.StickerId)) {
		return nil, invalidSticker("表情请求无效")
	}
	originals, err := sticker.NormalizeOriginals(req.OriginalMd5S)
	if err != nil {
		return nil, err
	}
	if len(originals) > 0 && req.Action != sticker.StickerAction_LOOKUP && req.Action != sticker.StickerAction_SAVE {
		return nil, invalidSticker("原图参数不适用于该操作")
	}
	var items []model.Sticker
	resp := &sticker.StickerLibrary{}
	db := m.DB.WithContext(ctx)
	// 只读查询不加用户行锁。只返回本次传入的 MD5 命中结果，不读取整份收藏。
	if req.Action == sticker.StickerAction_LOOKUP {
		if len(originals) == 0 {
			return nil, invalidSticker("请选择原图")
		}
		resp.Originals, err = readOriginals(db.Where("original_md5 IN ?", originals))
		return resp, err
	}
	load := func(tx *gorm.DB) error {
		return tx.Model(&model.Sticker{}).Select("sticker.*").
			Joins("JOIN user_sticker AS us ON us.sticker_id = sticker.id").
			Where("us.user_id = ?", in.UserId).Order("us.position, us.sticker_id").Find(&items).Error
	}
	if req.Action == sticker.StickerAction_LIST {
		if err := load(db); err != nil {
			return nil, err
		}
	} else {
		err := db.Transaction(func(tx *gorm.DB) error {
			var owner model.UserInfo
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Select("user_id").Take(&owner, "user_id = ?", in.UserId).Error; err != nil {
				return err
			}
			if err := load(tx); err != nil {
				return err
			}
			idx := slices.IndexFunc(items, func(s model.Sticker) bool { return s.ID == req.StickerId })
			switch req.Action {
			case sticker.StickerAction_SAVE:
				if idx >= 0 {
					// 旧收藏再次按上传文件命中，可补齐原图索引。
					return bindOriginals(tx, req.StickerId, originals)
				}
				if len(items) >= maxFavorites {
					return invalidSticker("自定义表情已达上限，请先移除部分表情")
				}
				var asset model.Sticker
				if in.Format != "" {
					if in.Width == 0 || in.Height == 0 || in.Width > message.CustomStickerMaxSide || in.Height > message.CustomStickerMaxSide || in.Size == 0 || in.Size > message.CustomStickerMaxBytes ||
						!slices.Contains([]string{"jpeg", "png", "gif", "webp"}, in.Format) {
						return invalidSticker("表情资源无效")
					}
					asset = model.Sticker{ID: req.StickerId, Format: in.Format, Size: in.Size, Width: in.Width, Height: in.Height}
					if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&asset).Error; err != nil {
						return err
					}
				} else {
					result := tx.Where("id = ?", req.StickerId).Limit(1).Find(&asset)
					if result.Error != nil {
						return result.Error
					}
					if result.RowsAffected == 0 {
						resp.UploadRequired = true
						return nil
					}
				}
				if err := bindOriginals(tx, req.StickerId, originals); err != nil {
					return err
				}
				items = slices.Insert(items, 0, asset)
			case sticker.StickerAction_REMOVE:
				if idx < 0 {
					return nil
				}
				if err := tx.Where("user_id = ? AND sticker_id = ?", in.UserId, req.StickerId).Delete(&model.UserSticker{}).Error; err != nil {
					return err
				}
				items = slices.Delete(items, idx, idx+1)
			case sticker.StickerAction_MOVE:
				if idx < 0 || req.StickerId == req.BeforeId {
					return invalidSticker("表情位置已变更，请刷新")
				}
				var err error
				items, err = moveBefore(items, idx, req.BeforeId)
				if err != nil {
					return err
				}
			default:
				return invalidSticker("未知的表情操作")
			}
			if len(items) == 0 {
				return nil
			}
			links := make([]model.UserSticker, len(items))
			for i, item := range items {
				links[i] = model.UserSticker{UserID: in.UserId, StickerID: item.ID, Position: uint32(i)}
			}
			return tx.Clauses(clause.OnConflict{DoUpdates: clause.AssignmentColumns([]string{"position"})}).Create(&links).Error
		})
		if err != nil {
			return nil, err
		}
	}
	if resp.UploadRequired || len(items) == 0 {
		return resp, nil
	}
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
		resp.Stickers = append(resp.Stickers, message.CustomSticker(item.ID, item.Width, item.Height))
	}
	resp.Originals, err = readOriginals(db.Where("sticker_id IN ?", ids))
	return resp, err
}

func readOriginals(query *gorm.DB) (map[string]string, error) {
	var rows []model.StickerOriginal
	if err := query.Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make(map[string]string, len(rows))
	for _, row := range rows {
		result[row.OriginalMD5] = row.StickerID
	}
	return result, nil
}

// 与收藏关系在同一事务提交。首次登记的映射固定，避免不同设备的编码结果互相覆盖。
func bindOriginals(tx *gorm.DB, id string, originals []string) error {
	if len(originals) == 0 {
		return nil
	}
	rows := make([]model.StickerOriginal, len(originals))
	for i, md5 := range originals {
		rows[i] = model.StickerOriginal{OriginalMD5: md5, StickerID: id}
	}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error; err != nil {
		return err
	}
	// 并发首次登记时读取已提交的映射，冲突则回滚，不产生重复收藏。
	bound, err := readOriginals(tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("original_md5 IN ?", originals))
	if err != nil {
		return err
	}
	for _, md5 := range originals {
		if bound[md5] != id {
			return invalidSticker("原图已关联其他表情，请重新添加")
		}
	}
	return nil
}

func moveBefore(items []model.Sticker, from int, before string) ([]model.Sticker, error) {
	to := len(items)
	if before != "" {
		to = slices.IndexFunc(items, func(s model.Sticker) bool { return s.ID == before })
		if to < 0 {
			return nil, invalidSticker("表情位置已变更，请刷新")
		}
	}
	if from < to {
		to--
	}
	item := items[from]
	return slices.Insert(slices.Delete(items, from, from+1), to, item), nil
}
