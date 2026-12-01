package routing

import (
	"context"
	"math/rand"
	"strconv"
	"time"
)

// blockListSentinel 黑名单集合哨兵成员（0 不会是有效用户 ID）。
// 每次全量写入均携带该哨兵，保证拉黑列表为空时集合键依然存在（EXISTS == 1），
// 从而区分「缓存 miss（需回源 MySQL）」与「确实未拉黑任何人（命中空集合）」。
const blockListSentinel = "0"

// replaceBlockedScript 原子全量替换用户黑名单集合并设置过期时间。
// ARGV[1] = ttl 秒数，ARGV[2..] = 哨兵及被拉黑用户 ID。
const replaceBlockedScript = `
redis.call('DEL', KEYS[1])
for i = 2, #ARGV do
	redis.call('SADD', KEYS[1], ARGV[i])
end
redis.call('EXPIRE', KEYS[1], ARGV[1])
return 1
`

// addBlockedUserScript 仅在黑名单集合已存在时增量添加，避免构造出缺项的残缺集合。
const addBlockedUserScript = `
if redis.call('EXISTS', KEYS[1]) == 0 then
	return 0
end
redis.call('SADD', KEYS[1], ARGV[1])
return 1
`

// isUserBlockedScript 单次往返完成「存在性检查 + 成员判定」：
//   - 返回 -1：缓存 miss，调用方应回源权威存储并回填
//   - 返回  1：已拉黑
//   - 返回  0：缓存命中且未拉黑
const isUserBlockedScript = `
if redis.call('EXISTS', KEYS[1]) == 0 then
	return -1
end
return redis.call('SISMEMBER', KEYS[1], ARGV[1])
`

// ReplaceBlockedUsers 全量替换某用户的黑名单缓存（回源 MySQL 后的原子回填）。
// ttl <= 0 时使用 DefaultBlockTTL 并附加随机抖动。
func (t *Table) ReplaceBlockedUsers(ctx context.Context, userID uint64, blockedIDs []uint64, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = DefaultBlockTTL + time.Duration(rand.Int63n(int64(blockTTLJitter)))
	}

	args := make([]interface{}, 0, len(blockedIDs)+2)
	args = append(args, int(ttl.Seconds()), blockListSentinel)
	for _, id := range blockedIDs {
		if id == 0 {
			continue
		}
		args = append(args, strconv.FormatUint(id, 10))
	}
	_, err := t.client.EvalCtx(ctx, replaceBlockedScript, []string{userBlockKey(userID)}, args...)
	return err
}

// AddBlockedUser 增量写入拉黑目标（仅当该用户黑名单集合已存在时生效）。
// 返回 applied=false 表示缓存集合尚未建立，调用方需回源全量重建。
func (t *Table) AddBlockedUser(ctx context.Context, userID, targetID uint64) (applied bool, err error) {
	if userID == 0 || targetID == 0 {
		return true, nil
	}
	raw, err := t.client.EvalCtx(ctx, addBlockedUserScript,
		[]string{userBlockKey(userID)}, strconv.FormatUint(targetID, 10))
	if err != nil {
		return false, err
	}
	res, _ := raw.(int64)
	return res == 1, nil
}

// RemoveBlockedUser 从黑名单集合移除目标（集合不存在时天然无操作，且保留哨兵）。
func (t *Table) RemoveBlockedUser(ctx context.Context, userID, targetID uint64) error {
	if userID == 0 || targetID == 0 {
		return nil
	}
	_, err := t.client.EvalCtx(ctx, `return redis.call('SREM', KEYS[1], ARGV[1])`,
		[]string{userBlockKey(userID)}, strconv.FormatUint(targetID, 10))
	return err
}

// IsUserBlocked 查询 blockerID 是否拉黑了 targetID。
// hit=false 表示缓存 miss（或未初始化），需由调用方回源 DB。
func (t *Table) IsUserBlocked(ctx context.Context, blockerID, targetID uint64) (blocked bool, hit bool, err error) {
	if blockerID == 0 || targetID == 0 {
		return false, true, nil
	}
	raw, err := t.client.EvalCtx(ctx, isUserBlockedScript,
		[]string{userBlockKey(blockerID)}, strconv.FormatUint(targetID, 10))
	if err != nil {
		return false, false, err
	}
	res, _ := raw.(int64)
	if res < 0 {
		return false, false, nil
	}
	return res == 1, true, nil
}
