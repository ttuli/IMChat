package dao

import (
	"context"
	"fmt"
	"time"

	model "IM2/internal/model"
	"IM2/pkg/logger"
	"IM2/pkg/redisx"

	jsoniter "github.com/json-iterator/go"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var json = jsoniter.ConfigCompatibleWithStandardLibrary

// 缓存过期时间
const (
	cacheExpireSeconds     = 3600         // 正常缓存1小时
	nullCacheExpireSeconds = 60           // 空值缓存过期时间（防穿透）
	nullCacheValue         = "NULL_CACHE" // 空值缓存标记
)

type GroupDAO struct {
	*gorm.DB
	*redisx.Client
}

func NewGroupDAO(dbSource string, redisSource redis.RedisConf) *GroupDAO {
	db, err := gorm.Open(mysql.Open(dbSource), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	if err := db.AutoMigrate(&model.Group{}, &model.GroupMember{}); err != nil {
		panic(err)
	}

	client, err := redisx.NewClient(redisSource,
		redisx.WithDefaultTTL(time.Duration(cacheExpireSeconds)*time.Second),
		redisx.WithKeyPrefix("group:id:"),
	)
	if err != nil {
		panic(err)
	}

	return &GroupDAO{
		DB:     db,
		Client: client,
	}
}

func (m *GroupDAO) Transaction(ctx context.Context, fc func(tx *gorm.DB) error) error {
	return m.DB.WithContext(ctx).Transaction(fc)
}

// InsertGroup 创建群组
func (m *GroupDAO) InsertGroup(ctx context.Context, data *model.Group) error {
	if err := m.DB.WithContext(ctx).Create(data).Error; err != nil {
		return err
	}
	// 写缓存
	if bs, err := json.Marshal(data); err == nil {
		if err := m.SetexCtx(ctx, fmt.Sprintf("%d", data.ID), string(bs), cacheExpireSeconds); err != nil {
			logger.Errorf("设置群组缓存失败: %v", err)
		}
	}
	return nil
}

// FindByID 根据ID查找群组
func (m *GroupDAO) FindByID(ctx context.Context, id uint64) (*model.Group, error) {
	// 1. 先查缓存
	cacheKey := fmt.Sprintf("%d", id)
	res, _ := m.GetCtx(ctx, cacheKey)
	if res == nullCacheValue {
		return nil, gorm.ErrRecordNotFound
	}
	if res != "" {
		var g model.Group
		if err := json.Unmarshal([]byte(res), &g); err == nil {
			return &g, nil
		}
		m.DelCtx(ctx, cacheKey)
	}

	// 2. 查数据库
	var g model.Group
	if err := m.DB.WithContext(ctx).Where("id = ?", id).First(&g).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			m.SetexCtx(ctx, cacheKey, nullCacheValue, nullCacheExpireSeconds)
		}
		return nil, err
	}

	// 3. 写缓存
	if bs, err := json.Marshal(&g); err == nil {
		if err := m.SetexCtx(ctx, cacheKey, string(bs), cacheExpireSeconds); err != nil {
			logger.Errorf("设置群组缓存失败: %v", err)
		}
	}
	return &g, nil
}

// FindByIDs 批量查询群组
func (m *GroupDAO) FindByIDs(ctx context.Context, ids []uint64) ([]*model.Group, error) {
	if len(ids) == 0 {
		return []*model.Group{}, nil
	}

	// 1. 构建缓存 key 列表
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, fmt.Sprintf("%d", id))
	}

	// 2. 批量查缓存
	res, err := m.MgetCtx(ctx, keys...)
	if err != nil {
		logger.Errorf("批量查询群组缓存失败: %v", err)
		return m.findByIDsFromDB(ctx, ids)
	}

	// 3. 解析缓存结果，找出缺失的 ID
	var missingIDs []uint64
	groupMap := make(map[uint64]*model.Group, len(ids))

	for i, v := range res {
		if v == "" {
			missingIDs = append(missingIDs, ids[i])
			continue
		}
		if v == nullCacheValue {
			continue // 命中空值缓存，相当于确定不存在，略过
		}
		var g model.Group
		if err := json.Unmarshal([]byte(v), &g); err != nil {
			missingIDs = append(missingIDs, ids[i])
			continue
		}
		groupMap[g.ID] = &g
	}

	// 4. 查询缺失的群组
	if len(missingIDs) > 0 {
		dbGroups, err := m.findByIDsFromDB(ctx, missingIDs)
		if err != nil {
			return nil, err
		}
		for _, g := range dbGroups {
			groupMap[g.ID] = g
			// 异步写缓存
			go func(grp *model.Group) {
				if bs, err := json.Marshal(grp); err == nil {
					if err := m.SetexCtx(context.Background(), fmt.Sprintf("%d", grp.ID), string(bs), cacheExpireSeconds); err != nil {
						logger.Errorf("设置群组缓存失败: %v", err)
					}
				}
			}(g)
		}
	}

	// 5. 按原始顺序返回结果
	result := make([]*model.Group, 0, len(ids))
	for _, id := range ids {
		if g, ok := groupMap[id]; ok {
			result = append(result, g)
		}
	}

	return result, nil
}

func (m *GroupDAO) findByIDsFromDB(ctx context.Context, ids []uint64) ([]*model.Group, error) {
	var groups []*model.Group
	if err := m.DB.WithContext(ctx).Where("id IN ?", ids).Find(&groups).Error; err != nil {
		return nil, err
	}

	// 找出缺失的 ID 加入空值缓存防穿透
	if len(groups) < len(ids) {
		found := make(map[uint64]bool)
		for _, g := range groups {
			found[g.ID] = true
		}
		for _, id := range ids {
			if !found[id] {
				go m.SetexCtx(context.Background(), fmt.Sprintf("%d", id), nullCacheValue, nullCacheExpireSeconds)
			}
		}
	}

	return groups, nil
}

// UpdateGroup 在同一行锁内读取旧值并写入新值，避免用过期缓存判断本次改动。
func (m *GroupDAO) UpdateGroup(ctx context.Context, id uint64, edit func(*model.Group)) (before, after model.Group, err error) {
	err = m.Transaction(ctx, func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", id).First(&before).Error; err != nil {
			return err
		}
		after = before
		edit(&after)
		if before == after {
			return nil
		}
		// Select 保留公告清空时的零值，不覆盖成员数量等其他字段。
		return tx.Select("Name", "Avatar", "Notice", "JoinType", "UpdateTime").Updates(&after).Error
	})
	if err != nil || before == after {
		return
	}

	idKey := fmt.Sprintf("%d", id)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}

	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return
}

// DeleteGroup 删除群组
func (m *GroupDAO) DeleteGroup(ctx context.Context, id uint64) error {
	idKey := fmt.Sprintf("%d", id)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}
	if err := m.DB.WithContext(ctx).Delete(&model.Group{}, id).Error; err != nil {
		return err
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return nil
}

// FindGroupsByUserID 查询用户所在的群组ID列表
func (m *GroupDAO) FindGroupIDsByUserID(ctx context.Context, userID uint64, limit, offset int) ([]uint64, int64, error) {
	var groupIDs []uint64
	var total int64

	query := m.DB.WithContext(ctx).Table("group_member").
		Select("group_id").
		Where("user_id = ?", userID)

	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	if limit > 0 {
		query = query.Limit(limit).Offset(offset)
	}

	if err := query.Pluck("group_id", &groupIDs).Error; err != nil {
		return nil, 0, err
	}

	return groupIDs, total, nil
}

// SearchByName 通过名称模糊搜索群组
func (m *GroupDAO) SearchByName(ctx context.Context, keyword string, limit, offset int) ([]*model.Group, int64, error) {
	var groups []*model.Group
	var total int64

	query := m.DB.WithContext(ctx).Model(&model.Group{}).
		Where("name LIKE ?", "%"+keyword+"%").
		Order("id ASC")

	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	if limit > 0 {
		query = query.Limit(limit).Offset(offset)
	}

	if err := query.Find(&groups).Error; err != nil {
		return nil, 0, err
	}

	return groups, total, nil
}

// ==================== 群成员管理 ====================

// InsertMember 添加单个成员，并在同一事务内将群人数 +1
func (m *GroupDAO) InsertMember(ctx context.Context, member *model.GroupMember) error {
	idKey := fmt.Sprintf("%d", member.GroupID)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}
	err := m.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(member).Error; err != nil {
			return err
		}
		return tx.Model(&model.Group{}).
			Where("id = ?", member.GroupID).
			UpdateColumn("member_count", gorm.Expr("member_count + 1")).Error
	})
	if err != nil {
		return err
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return nil
}

// InsertMembers 批量添加成员
func (m *GroupDAO) InsertMembers(ctx context.Context, members []*model.GroupMember) error {
	if len(members) == 0 {
		return nil
	}
	return m.DB.WithContext(ctx).Create(&members).Error
}

// FindMembersByGroupID 查询群成员列表
func (m *GroupDAO) FindMembersByGroupID(ctx context.Context, groupID uint64) ([]*model.GroupMember, error) {
	var members []*model.GroupMember
	if err := m.DB.WithContext(ctx).Where("group_id = ?", groupID).Find(&members).Error; err != nil {
		return nil, err
	}
	return members, nil
}

// FindManagersByGroupID 查询群管理员和群主列表
func (m *GroupDAO) FindManagersByGroupID(ctx context.Context, groupID uint64) ([]*model.GroupMember, error) {
	var members []*model.GroupMember
	if err := m.DB.WithContext(ctx).
		Where("group_id = ? AND role IN ?", groupID, []int8{model.GroupRoleOwner, model.GroupRoleAdmin}).
		Find(&members).Error; err != nil {
		return nil, err
	}
	return members, nil
}

// FindMember 查询单个成员
func (m *GroupDAO) FindMember(ctx context.Context, groupID, userID uint64) (*model.GroupMember, error) {
	var member model.GroupMember
	if err := m.DB.WithContext(ctx).
		Where("group_id = ? AND user_id = ?", groupID, userID).
		First(&member).Error; err != nil {
		return nil, err
	}
	return &member, nil
}

// UpdateMember 更新成员信息
func (m *GroupDAO) UpdateMember(ctx context.Context, groupID, userID uint64, updates map[string]any) error {
	return m.DB.WithContext(ctx).Model(&model.GroupMember{}).
		Where("group_id = ? AND user_id = ?", groupID, userID).
		Updates(updates).Error
}

// DeleteMember 删除成员，并在同一事务内将群人数 -1
func (m *GroupDAO) DeleteMember(ctx context.Context, groupID, userID uint64) error {
	idKey := fmt.Sprintf("%d", groupID)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}
	err := m.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("group_id = ? AND user_id = ?", groupID, userID).
			Delete(&model.GroupMember{}).Error; err != nil {
			return err
		}
		return tx.Model(&model.Group{}).
			Where("id = ?", groupID).
			UpdateColumn("member_count", gorm.Expr("member_count - 1")).Error
	})
	if err != nil {
		return err
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return nil
}

// DeleteMembers 批量删除成员（单事务），并按实际删除行数递减群人数
func (m *GroupDAO) DeleteMembers(ctx context.Context, groupID uint64, userIDs []uint64) (int64, error) {
	if len(userIDs) == 0 {
		return 0, nil
	}
	idKey := fmt.Sprintf("%d", groupID)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}
	var removed int64
	err := m.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Where("group_id = ? AND user_id IN ?", groupID, userIDs).
			Delete(&model.GroupMember{})
		if res.Error != nil {
			return res.Error
		}
		removed = res.RowsAffected
		if removed == 0 {
			return nil
		}
		return tx.Model(&model.Group{}).
			Where("id = ?", groupID).
			UpdateColumn("member_count", gorm.Expr("member_count - ?", removed)).Error
	})
	if err != nil {
		return 0, err
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return removed, nil
}

// DeleteMembersByGroupID 删除群所有成员
func (m *GroupDAO) DeleteMembersByGroupID(ctx context.Context, groupID uint64) error {
	return m.DB.WithContext(ctx).
		Where("group_id = ?", groupID).
		Delete(&model.GroupMember{}).Error
}

// CountMembers 统计群成员数
func (m *GroupDAO) CountMembers(ctx context.Context, groupID uint64) (int64, error) {
	var count int64
	if err := m.DB.WithContext(ctx).Model(&model.GroupMember{}).
		Where("group_id = ?", groupID).
		Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
}

// IncrMemberCount 原子地更新群成员数（delta 为正数时增加，负数时减少）
func (m *GroupDAO) IncrMemberCount(ctx context.Context, groupID uint64, delta int) error {
	idKey := fmt.Sprintf("%d", groupID)
	if _, err := m.DelCtx(ctx, idKey); err != nil {
		logger.Errorf("删除群组缓存失败: %v", err)
	}
	if err := m.DB.WithContext(ctx).Model(&model.Group{}).
		Where("id = ?", groupID).
		UpdateColumn("member_count", gorm.Expr("member_count + ?", delta)).Error; err != nil {
		return err
	}
	go func() {
		time.Sleep(500 * time.Millisecond)
		if _, err := m.DelCtx(context.Background(), idKey); err != nil {
			logger.Errorf("延迟删除群组缓存失败: %v", err)
		}
	}()
	return nil
}

// IsMember 检查是否是群成员
func (m *GroupDAO) IsMember(ctx context.Context, groupID, userID uint64) (bool, error) {
	var count int64
	if err := m.DB.WithContext(ctx).Model(&model.GroupMember{}).
		Where("group_id = ? AND user_id = ?", groupID, userID).
		Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

// FindAdminGroupIDs 查询用户是管理员或群主的群ID列表
func (m *GroupDAO) FindAdminGroupIDs(ctx context.Context, userID uint64) ([]uint64, error) {
	var groupIDs []uint64
	if err := m.DB.WithContext(ctx).Table("group_member").
		Select("group_id").
		Where("user_id = ? AND role IN ?", userID, []int8{model.GroupRoleOwner, model.GroupRoleAdmin}).
		Pluck("group_id", &groupIDs).Error; err != nil {
		return nil, err
	}
	return groupIDs, nil
}

// FindAllGroupIDsByUserID 查询用户所在的所有群ID列表（无分页版本）
func (m *GroupDAO) FindAllGroupIDsByUserID(ctx context.Context, userID uint64) ([]uint64, error) {
	var groupIDs []uint64
	if err := m.DB.WithContext(ctx).Model(&model.GroupMember{}).
		Where("user_id = ?", userID).
		Pluck("group_id", &groupIDs).Error; err != nil {
		return nil, err
	}
	fmt.Println(groupIDs)
	return groupIDs, nil
}

// CreateGroupWithMembers 创建群聊并添加成员（事务）
func (m *GroupDAO) CreateGroupWithMembers(ctx context.Context, group *model.Group, members []*model.GroupMember) error {
	return m.Transaction(ctx, func(tx *gorm.DB) error {
		if err := tx.Create(group).Error; err != nil {
			return err
		}
		if len(members) > 0 {
			if err := tx.Create(&members).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
