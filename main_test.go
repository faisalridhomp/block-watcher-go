package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// mockRPC returns an httptest server that answers eth_blockNumber with
// the given sequence of block numbers, repeating the last one.
func mockRPC(t *testing.T, blocks []uint64) *httptest.Server {
	t.Helper()
	var i atomic.Int64
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rpcRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if req.Method != "eth_blockNumber" {
			t.Errorf("method = %q, want eth_blockNumber", req.Method)
		}
		idx := int(i.Add(1)) - 1
		if idx >= len(blocks) {
			idx = len(blocks) - 1
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":"0x%x"}`, req.ID, blocks[idx])
	}))
}

func TestParseHexUint(t *testing.T) {
	for in, want := range map[string]uint64{"0x0": 0, "0x10": 16, "0x10d4f": 68943} {
		got, err := parseHexUint(in)
		if err != nil || got != want {
			t.Errorf("parseHexUint(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "123", "0xzz"} {
		if _, err := parseHexUint(in); err == nil {
			t.Errorf("parseHexUint(%q) succeeded, want error", in)
		}
	}
}

func TestWatchDetectsNewBlocks(t *testing.T) {
	srv := mockRPC(t, []uint64{100, 100, 101, 103})
	defer srv.Close()

	var out strings.Builder
	st := watch(context.Background(), newRPCClient(srv.URL, time.Second), time.Millisecond, 4, &out)

	if st.Polls != 4 || st.Errors != 0 {
		t.Errorf("polls/errors = %d/%d, want 4/0", st.Polls, st.Errors)
	}
	if st.NewBlocks != 2 || st.BlocksSeen != 3 {
		t.Errorf("newBlocks/blocksSeen = %d/%d, want 2/3", st.NewBlocks, st.BlocksSeen)
	}
	if st.FirstBlock != 100 || st.LastBlock != 103 {
		t.Errorf("first/last = %d/%d, want 100/103", st.FirstBlock, st.LastBlock)
	}
	if st.GapCount != 2 {
		t.Errorf("gapCount = %d, want 2", st.GapCount)
	}
	for _, want := range []string{"block=100", "(no new block)", "block=101  +1", "block=103  +2", "since_last_new="} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
}

func TestWatchHeadMovesBackwards(t *testing.T) {
	srv := mockRPC(t, []uint64{105, 104})
	defer srv.Close()

	var out strings.Builder
	st := watch(context.Background(), newRPCClient(srv.URL, time.Second), time.Millisecond, 2, &out)
	if st.NewBlocks != 0 {
		t.Errorf("newBlocks = %d, want 0", st.NewBlocks)
	}
	if !strings.Contains(out.String(), "head moved backwards") {
		t.Errorf("output missing backwards warning:\n%s", out.String())
	}
}

func TestWatchRPCErrorKeepsGoing(t *testing.T) {
	var i atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if i.Add(1) == 1 {
			fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}}`)
			return
		}
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":"0x2a"}`)
	}))
	defer srv.Close()

	var out strings.Builder
	st := watch(context.Background(), newRPCClient(srv.URL, time.Second), time.Millisecond, 2, &out)
	if st.Errors != 1 || st.LastBlock != 42 {
		t.Errorf("errors/last = %d/%d, want 1/42\n%s", st.Errors, st.LastBlock, out.String())
	}
}

func TestWatchContextCancel(t *testing.T) {
	srv := mockRPC(t, []uint64{7})
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan stats, 1)
	go func() {
		var out strings.Builder
		done <- watch(ctx, newRPCClient(srv.URL, time.Second), 10*time.Millisecond, 0, &out)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case st := <-done:
		if st.Polls == 0 {
			t.Error("expected at least one poll before cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watch did not stop after context cancel")
	}
}
