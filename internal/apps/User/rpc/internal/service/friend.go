package service

import (
	"context"
	"database/sql"

	model "IM2/internal/model"
	"IM2/pkg/logger"
	"IM2/pkg/proto/transport"
	"IM2/pkg/proto/util"
	"IM2/pkg/xerr"

	"gorm.io/gorm"
)

// ========== 好友管理 ==========

// GetFriends 获取好友列表（返回全部）
func (s *UserService) GetFriends(ctx context.Context, userID uint64) ([]*model.UserFriend, error) {
	friends, _, err := s.svcCtx.FriendDAO.FindFriendsByUserID(ctx, userID, -1, 0)
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "查询好友列表失败")
	}
	return friends, nil
}

// UpdateFriend 更新好友信息（备注、拉黑、星标）
func (s *UserService) UpdateFriend(ctx context.Context, userID, friendID uint64, remark string, blocked, starred bool) (*model.UserFriend, error) {
	// 检查好友关系是否存在
	_, err := s.svcCtx.FriendDAO.FindFriendRelation(ctx, userID, friendID)
	if err == gorm.ErrRecordNotFound {
		return nil, xerr.New(transport.ErrorCode_ERR_NOT_FOUND, "好友关系不存在")
	}
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "查询好友关系失败")
	}

	updates := map[string]any{
		"remark":  remark,
		"blocked": sql.NullBool{Bool: blocked, Valid: true},
		"starred": sql.NullBool{Bool: starred, Valid: true},
	}
	if err := s.svcCtx.FriendDAO.UpdateFriend(ctx, userID, friendID, updates); err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "更新好友信息失败")
	}

	s.syncBlockedCache(ctx, userID, friendID, blocked)

	friend, err := s.svcCtx.FriendDAO.FindFriendRelation(ctx, userID, friendID)
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "查询更新后的好友信息失败")
	}

	return friend, nil
}

// DeleteFriend 删除好友（双向删除）
func (s *UserService) DeleteFriend(ctx context.Context, userID, friendID uint64) error {
	// 1. 检查好友关系是否存在，用于构造删除通知
	friendRecord, err := s.svcCtx.FriendDAO.FindFriendRelation(ctx, userID, friendID)
	if err == gorm.ErrRecordNotFound {
		return xerr.New(transport.ErrorCode_ERR_NOT_FOUND, "好友关系不存在")
	}
	if err != nil {
		return xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "查询好友关系失败")
	}

	// 2. 数据库事务中原子删除双向好友关系
	if err := s.svcCtx.FriendDAO.DeleteFriend(ctx, userID, friendID); err != nil {
		if err == gorm.ErrRecordNotFound {
			return xerr.New(transport.ErrorCode_ERR_NOT_FOUND, "好友关系不存在")
		}
		return xerr.Wrap(err, transport.ErrorCode_ERR_DATABASE, "删除好友关系失败")
	}

	s.clearBlockedPairCache(ctx, userID, friendID)

	// 3. 通知被删除的一方（操作方由 RPC 返回值感知）
	if msg, err := util.NewFriendUpdateMsg(transport.MessageType_FRIEND_DELETED, friendRecord, friendID); err == nil {
		s.svcCtx.Notifier.Publish(ctx, msg)
	}

	return nil
}

// syncBlockedCache 在拉黑状态变更时同步直写 Redis 集合；若集合尚不存在（未命中），
// 拉黑场景回源 DB 全量回填，避免建出只有一条记录的残缺黑名单。
func (s *UserService) syncBlockedCache(ctx context.Context, userID, friendID uint64, blocked bool) {
	if s.svcCtx.Routes == nil {
		return
	}
	if blocked {
		applied, err := s.svcCtx.Routes.AddBlockedUser(ctx, userID, friendID)
		if err == nil && applied {
			return
		}
		if err != nil {
			logger.Errorf("[UserService] add blocked cache (%d -> %d) failed: %v", userID, friendID, err)
		}
		ids, qErr := s.svcCtx.FriendDAO.FindBlockedFriendIDs(ctx, userID)
		if qErr != nil {
			logger.Errorf("[UserService] query blocked friends for user %d failed: %v", userID, qErr)
			return
		}
		if rErr := s.svcCtx.Routes.ReplaceBlockedUsers(ctx, userID, ids, 0); rErr != nil {
			logger.Errorf("[UserService] replace blocked cache for user %d failed: %v", userID, rErr)
		}
		return
	}

	if err := s.svcCtx.Routes.RemoveBlockedUser(ctx, userID, friendID); err != nil {
		logger.Errorf("[UserService] remove blocked cache (%d -> %d) failed: %v", userID, friendID, err)
	}
}

// clearBlockedPairCache 双向清理两人之间的黑名单缓存（删好友 / 重加好友兜底）
func (s *UserService) clearBlockedPairCache(ctx context.Context, userA, userB uint64) {
	if s.svcCtx.Routes == nil {
		return
	}
	if err := s.svcCtx.Routes.RemoveBlockedUser(ctx, userA, userB); err != nil {
		logger.Errorf("[UserService] remove blocked cache (%d -> %d) failed: %v", userA, userB, err)
	}
	if err := s.svcCtx.Routes.RemoveBlockedUser(ctx, userB, userA); err != nil {
		logger.Errorf("[UserService] remove blocked cache (%d -> %d) failed: %v", userB, userA, err)
	}
}
