package blocks

import (
	"context"
	"sync"
	"testing"
	"time"

	userclient "IM2/internal/apps/User/rpc/client/user"
	userpb "IM2/internal/apps/User/rpc/user"

	"google.golang.org/grpc"
)

type memBlockStore struct {
	mu   sync.RWMutex
	data map[uint64]map[uint64]struct{}
}

func newMemBlockStore() *memBlockStore {
	return &memBlockStore{data: make(map[uint64]map[uint64]struct{})}
}

func (m *memBlockStore) IsUserBlocked(_ context.Context, blockerID, targetID uint64) (bool, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	set, ok := m.data[blockerID]
	if !ok {
		return false, false, nil
	}
	_, blocked := set[targetID]
	return blocked, true, nil
}

func (m *memBlockStore) ReplaceBlockedUsers(_ context.Context, userID uint64, blockedIDs []uint64, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := make(map[uint64]struct{}, len(blockedIDs))
	for _, id := range blockedIDs {
		if id != 0 {
			set[id] = struct{}{}
		}
	}
	m.data[userID] = set
	return nil
}

func (m *memBlockStore) remove(userID, targetID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if set, ok := m.data[userID]; ok {
		delete(set, targetID)
	}
}

type stubFriendFetcher struct {
	mu      sync.Mutex
	calls   int
	friends map[uint64][]*userpb.Friend
}

func (s *stubFriendFetcher) GetFriends(_ context.Context, in *userclient.GetFriendsReq, _ ...grpc.CallOption) (*userclient.GetFriendsResp, error) {
	s.mu.Lock()
	s.calls++
	list := s.friends[in.UserId]
	s.mu.Unlock()
	return &userclient.GetFriendsResp{Data: list}, nil
}

func TestCheckPair_OneWayAndMutualAndUnblock(t *testing.T) {
	ctx := context.Background()
	store := newMemBlockStore()
	_ = store.ReplaceBlockedUsers(ctx, 1, nil, 0)
	_ = store.ReplaceBlockedUsers(ctx, 2, nil, 0)
	c := NewChecker(store, nil)

	// 1. 互未拉黑
	st, err := c.CheckPair(ctx, 1, 2)
	if err != nil || st != BlockNone {
		t.Fatalf("expected BlockNone, got st=%v err=%v", st, err)
	}
	// 同用户直接放行
	if st, err := c.CheckPair(ctx, 1, 1); err != nil || st != BlockNone {
		t.Fatalf("same user expected BlockNone, got st=%v err=%v", st, err)
	}

	// 2. 仅 1 拉黑 2
	_ = store.ReplaceBlockedUsers(ctx, 1, []uint64{2}, 0)
	if st, _ := c.CheckPair(ctx, 1, 2); st != BlockBySelf {
		t.Fatalf("1->2 expected BlockBySelf, got %v", st)
	}
	if st, _ := c.CheckPair(ctx, 2, 1); st != BlockByPeer {
		t.Fatalf("2->1 expected BlockByPeer, got %v", st)
	}

	// 3. 相互拉黑（1 拉黑 2 且 2 拉黑 1）：双方均优先命中 BlockBySelf
	_ = store.ReplaceBlockedUsers(ctx, 2, []uint64{1}, 0)
	if st, _ := c.CheckPair(ctx, 1, 2); st != BlockBySelf {
		t.Fatalf("mutual 1->2 expected BlockBySelf, got %v", st)
	}
	if st, _ := c.CheckPair(ctx, 2, 1); st != BlockBySelf {
		t.Fatalf("mutual 2->1 expected BlockBySelf, got %v", st)
	}

	// 4. 仅 1 解除对 2 的拉黑（保留哨兵与 2 对 1 的拉黑）：1->2 转为 BlockByPeer，2->1 仍为 BlockBySelf
	store.remove(1, 2)
	if st, _ := c.CheckPair(ctx, 1, 2); st != BlockByPeer {
		t.Fatalf("after 1 unblocked 2, 1->2 expected BlockByPeer, got %v", st)
	}
	if st, _ := c.CheckPair(ctx, 2, 1); st != BlockBySelf {
		t.Fatalf("after 1 unblocked 2, 2->1 expected BlockBySelf, got %v", st)
	}

	// 5. 2 也解除对 1 的拉黑：双方恢复 BlockNone
	store.remove(2, 1)
	if st, _ := c.CheckPair(ctx, 1, 2); st != BlockNone {
		t.Fatalf("after both unblocked, 1->2 expected BlockNone, got %v", st)
	}
	if st, _ := c.CheckPair(ctx, 2, 1); st != BlockNone {
		t.Fatalf("after both unblocked, 2->1 expected BlockNone, got %v", st)
	}
}

func TestCheckPair_CacheMissFallbackAndEmptySentinel(t *testing.T) {
	ctx := context.Background()
	store := newMemBlockStore()
	// 用户 10 未拉黑任何人，用户 20 拉黑了用户 10
	fetcher := &stubFriendFetcher{
		friends: map[uint64][]*userpb.Friend{
			10: {{UserId: 10, FriendId: 20, Blocked: false}},
			20: {{UserId: 20, FriendId: 10, Blocked: true}},
		},
	}
	c := NewChecker(store, fetcher)

	// 首次查询：10 和 20 均 miss，各自回源 1 次，应命中 BlockByPeer
	st, err := c.CheckPair(ctx, 10, 20)
	if err != nil || st != BlockByPeer {
		t.Fatalf("expected BlockByPeer via fallback, got st=%v err=%v", st, err)
	}
	if fetcher.calls != 2 {
		t.Fatalf("expected 2 RPC calls on initial miss, got %d", fetcher.calls)
	}

	// 再次查询（含空黑名单的用户 10）：均应直接命中缓存（含空集合），不再回源 RPC
	st2, err := c.CheckPair(ctx, 10, 20)
	if err != nil || st2 != BlockByPeer {
		t.Fatalf("expected BlockByPeer on cached hit, got st=%v err=%v", st2, err)
	}
	if fetcher.calls != 2 {
		t.Fatalf("expected cached hit without extra RPC calls, got %d", fetcher.calls)
	}
}
