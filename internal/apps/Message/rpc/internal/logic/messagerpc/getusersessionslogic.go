package messagerpclogic

import (
	"context"

	"IM2/internal/apps/Message/rpc/internal/dao"
	"IM2/internal/apps/Message/rpc/internal/service"
	"IM2/internal/apps/Message/rpc/message"
	"IM2/internal/apps/Message/rpc/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetUserSessionsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetUserSessionsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetUserSessionsLogic {
	return &GetUserSessionsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *GetUserSessionsLogic) GetUserSessions(in *message.GetUserSessionsReq) (*message.GetUserSessionsResp, error) {
	userSess, err := service.NewMessageService(l.svcCtx).GetUserSessions(l.ctx, in.UserId)
	if err != nil {
		return nil, err
	}

	// Lamport seq 不连续，未读数改为批量筛桶 + 受限并发点查 MongoDB，避免逐会话串行 N+1 往返超时
	cursors := make([]dao.UnreadCursor, 0, len(userSess))
	for _, uc := range userSess {
		cursors = append(cursors, dao.UnreadCursor{
			SessionID: uc.SessionID,
			AfterSeq:  uc.LastReadSeq,
		})
	}
	unreadBySession := l.svcCtx.MessageDAO.CountUnreadBatch(l.ctx, cursors, in.UserId)

	list := make([]*message.UserSession, 0, len(userSess))
	for _, uc := range userSess {
		list = append(list, &message.UserSession{
			UserId:      uc.UserID,
			SessionId:   uc.SessionID,
			IsTop:       int32(uc.IsTop),
			IsDisturb:   int32(uc.IsDisturb),
			LastReadSeq: uc.LastReadSeq,
			CreateTime:  uc.CreateTime.UnixMilli(),
			UpdateTime:  uc.UpdateTime.UnixMilli(),
			UnreadCount: unreadBySession[uc.SessionID],
		})
	}

	return &message.GetUserSessionsResp{Sessions: list}, nil
}
