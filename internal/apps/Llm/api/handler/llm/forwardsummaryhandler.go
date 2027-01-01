package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"IM2/internal/apps/Llm/api/internal/logic/llm"
	"IM2/internal/apps/Llm/api/svc"
	"IM2/internal/apps/Llm/api/types"
	rpc "IM2/internal/apps/Llm/rpc/llm"
	"IM2/pkg/resultx"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func ForwardSummaryHandler(s *svc.ServiceContext) http.HandlerFunc {
	return summaryHandler(s, func() *types.ForwardSummaryRequest { return &types.ForwardSummaryRequest{} }, llm.ForwardSummary)
}

func GroupNoticeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return summaryHandler(s, func() *types.GroupNoticeRequest { return &types.GroupNoticeRequest{} }, llm.GroupNotice)
}

func summaryHandler[T proto.Message](s *svc.ServiceContext, create func() T, start func(context.Context, *svc.ServiceContext, T) (rpc.Llm_ForwardSummaryClient, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req := create()
		if err := resultx.ParseProto(r, req); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		// The normal go-zero timeout writer buffers responses. Bound the stream
		// here instead, and propagate disconnects all the way to the model.
		ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
		defer cancel()
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store, no-transform")
		w.Header().Set("X-Accel-Buffering", "no")
		rc := http.NewResponseController(w)
		send := func(kind, text string) error {
			data, _ := json.Marshal(text)
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data); err != nil {
				return err
			}
			return rc.Flush()
		}
		stream, err := start(ctx, s, req)
		if err != nil {
			if errors.Is(err, llm.ErrNoticeLimit) {
				_ = send("error", "limit")
			} else if errors.Is(err, llm.ErrNoText) {
				_ = send("error", "empty")
			} else {
				_ = send("error", "unavailable")
			}
			return
		}
		for {
			chunk, err := stream.Recv()
			if err == io.EOF {
				_ = send("done", "")
				return
			}
			if status.Code(err) == codes.FailedPrecondition {
				_ = send("error", "media")
				return
			}
			if err != nil {
				_ = send("error", "interrupted")
				return
			}
			if send("delta", chunk.Text) != nil {
				return
			}
		}
	}
}
