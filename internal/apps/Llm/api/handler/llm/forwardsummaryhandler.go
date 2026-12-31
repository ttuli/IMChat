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
	"IM2/pkg/resultx"
)

func ForwardSummaryHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.ForwardSummaryRequest
		if err := resultx.ParseProto(r, &req); err != nil {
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
		stream, err := llm.ForwardSummary(ctx, s, &req)
		if err != nil {
			if errors.Is(err, llm.ErrNoText) {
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
