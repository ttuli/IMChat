package blocks

import (
	"context"
	"fmt"
	"time"

	userclient "IM2/internal/apps/User/rpc/client/user"
	"IM2/pkg/logger"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
)

const defaultRpcTimeout = 3 * time.Second

// BlockStatus 描述 sender -> target 方向上的双向拉黑判定结果。
type BlockStatus int

const (
	// BlockNone 双方互未拉黑
	BlockNone BlockStatus = iota
	// BlockBySelf 发送/发起方已将接收方加入黑名单（相互拉黑时亦优先命中此项）
	BlockBySelf
	// BlockByPeer 接收方已将发送/发起方加入黑名单
	BlockByPeer
)

type blockStore interface {
	IsUserBlocked(ctx context.Context, blockerID, targetID uint64) (blocked bool, hit bool, err error)
	ReplaceBlockedUsers(ctx context.Context, userID uint64, blockedIDs []uint64, ttl time.Duration) error
}

type friendFetcher interface {
	GetFriends(ctx context.Context, in *userclient.GetFriendsReq, opts ...grpc.CallOption) (*userclient.GetFriendsResp, error)
}

// Checker 基于 Redis 黑名单集合 + UserRpc 回源的双向拉黑校验器。
type Checker struct {
	store      blockStore
	userRpc    friendFetcher
	sf         singleflight.Group
	rpcTimeout time.Duration
}

// NewChecker 创建黑名单校验器（userRpc 为 nil 时仅依赖 Redis 缓存，miss 时保守放行）。
func NewChecker(store blockStore, userRpc friendFetcher) *Checker {
	return &Checker{
		store:      store,
		userRpc:    userRpc,
		rpcTimeout: defaultRpcTimeout,
	}
}

// CheckPair 检查 senderID 与 targetID 之间的拉黑状态。
// 优先级：先判「senderID 是否拉黑 targetID」(BlockBySelf)，再判「targetID 是否拉黑 senderID」(BlockByPeer)。
// 因此相互拉黑时双方都会先命中 BlockBySelf，且单方解除后另一方会立即表现为 BlockByPeer。
func (c *Checker) CheckPair(ctx context.Context, senderID, targetID uint64) (BlockStatus, error) {
	if senderID == 0 || targetID == 0 || senderID == targetID {
		return BlockNone, nil
	}

	selfBlocked, errSelf := c.isBlocked(ctx, senderID, targetID)
	if errSelf == nil && selfBlocked {
		return BlockBySelf, nil
	}

	peerBlocked, errPeer := c.isBlocked(ctx, targetID, senderID)
	if errPeer == nil && peerBlocked {
		return BlockByPeer, nil
	}

	if errSelf != nil {
		return BlockNone, errSelf
	}
	if errPeer != nil {
		return BlockNone, errPeer
	}
	return BlockNone, nil
}

func (c *Checker) isBlocked(ctx context.Context, blockerID, targetID uint64) (bool, error) {
	var storeErr error
	if c.store != nil {
		blocked, hit, err := c.store.IsUserBlocked(ctx, blockerID, targetID)
		if err == nil && hit {
			return blocked, nil
		}
		if err != nil {
			storeErr = err
			logger.Errorf("[BlockChecker] read block cache (%d -> %d) failed: %v", blockerID, targetID, err)
		}
	}

	if c.userRpc == nil {
		return false, storeErr
	}

	v, err, _ := c.sf.Do(fmt.Sprintf("block:%d", blockerID), func() (interface{}, error) {
		return c.loadFromUserRpc(ctx, blockerID)
	})
	if err != nil {
		return false, err
	}
	blockedSet := v.(map[uint64]struct{})
	_, ok := blockedSet[targetID]
	return ok, nil
}

func (c *Checker) loadFromUserRpc(ctx context.Context, blockerID uint64) (map[uint64]struct{}, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, c.rpcTimeout)
	defer cancel()

	resp, err := c.userRpc.GetFriends(rpcCtx, &userclient.GetFriendsReq{UserId: blockerID})
	if err != nil {
		return nil, fmt.Errorf("load friends of user %d from user rpc: %w", blockerID, err)
	}

	ids := make([]uint64, 0)
	blockedSet := make(map[uint64]struct{})
	for _, f := range resp.GetData() {
		if f != nil && f.Blocked && f.FriendId != 0 {
			ids = append(ids, f.FriendId)
			blockedSet[f.FriendId] = struct{}{}
		}
	}

	if c.store != nil {
		if rErr := c.store.ReplaceBlockedUsers(ctx, blockerID, ids, 0); rErr != nil {
			logger.Errorf("[BlockChecker] refill block cache for user %d failed: %v", blockerID, rErr)
		}
	}
	return blockedSet, nil
}
