package members

import (
	"context"
	"testing"

	"IM2/internal/apps/Group/rpc/client/grouprpc"
)

type stubGroupRpc struct {
	grouprpc.GroupRpc
}

func TestNewProvider_StoresGroupRpc(t *testing.T) {
	stub := &stubGroupRpc{}
	p := NewProvider(nil, stub)
	if p.groupRpc == nil {
		t.Fatal("expected NewProvider to store non-nil groupRpc")
	}
}

func TestLoadFromGroupRpc_NilClientReturnsErrorWithoutPanic(t *testing.T) {
	p := NewProvider(nil, nil)
	ids, err := p.loadFromGroupRpc(context.Background(), 10000007)
	if err == nil {
		t.Fatal("expected error when groupRpc is nil, got nil")
	}
	if ids != nil {
		t.Fatalf("expected nil ids on error, got %v", ids)
	}
}
