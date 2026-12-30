package svc

import (
	"IM2/internal/apps/Llm/rpc/internal/media"
	"context"
	"errors"
)

func (s *ServiceContext) StartMedia() error {
	worker, err := media.Start(s.Config.Media)
	if err != nil {
		return err
	}
	s.media = worker
	return nil
}
func (s *ServiceContext) StopMedia() error {
	s.media.Stop()
	return nil
}

type MediaEntry = media.Entry

// MediaBatch is internal to the Llm service. No public URL/key lookup.
func (s *ServiceContext) MediaBatch(ctx context.Context, session string, ids []string) (map[string]MediaEntry, error) {
	if s.media == nil {
		return nil, errors.New("media recognition disabled")
	}
	return s.media.Batch(ctx, session, ids)
}
