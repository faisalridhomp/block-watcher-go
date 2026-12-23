// Command block-watcher-go polls eth_blockNumber on an EVM JSON-RPC
// endpoint, reports each new block as it appears, and records the RPC
// latency of every poll plus the observed time between new blocks.
//
// Standard library only.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"
)

// rpcClient is a minimal JSON-RPC 2.0 client for a single endpoint.
type rpcClient struct {
	url  string
	http *http.Client
}

func newRPCClient(url string, timeout time.Duration) *rpcClient {
	return &rpcClient{url: url, http: &http.Client{Timeout: timeout}}
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type rpcResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// call performs one JSON-RPC call and returns the raw result and the
// wall-clock latency of the HTTP round trip.
func (c *rpcClient) call(ctx context.Context, method string, params []any) (json.RawMessage, time.Duration, error) {
	if params == nil {
		params = []any{}
	}
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: 1, Method: method, Params: params})
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := c.http.Do(req)
	latency := time.Since(start)
	if err != nil {
		return nil, latency, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, latency, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, latency, fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	var rpcResp rpcResponse
	if err := json.Unmarshal(data, &rpcResp); err != nil {
		return nil, latency, fmt.Errorf("decode response: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, latency, fmt.Errorf("rpc error %d: %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, latency, nil
}

// parseHexUint parses a JSON-RPC hex quantity such as "0x10d4f".
func parseHexUint(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "0x") && !strings.HasPrefix(s, "0X") {
		return 0, fmt.Errorf("not a hex quantity: %q", s)
	}
	return strconv.ParseUint(s[2:], 16, 64)
}

// blockNumber fetches the current head block number.
func (c *rpcClient) blockNumber(ctx context.Context) (uint64, time.Duration, error) {
	raw, latency, err := c.call(ctx, "eth_blockNumber", nil)
	if err != nil {
		return 0, latency, err
	}
	var hexStr string
	if err := json.Unmarshal(raw, &hexStr); err != nil {
		return 0, latency, fmt.Errorf("decode block number: %w", err)
	}
	n, err := parseHexUint(hexStr)
	return n, latency, err
}

// stats summarises a watch session.
type stats struct {
	Polls       int
	Errors      int
	NewBlocks   int // polls where the head advanced past the previous poll
	BlocksSeen  uint64
	FirstBlock  uint64
	LastBlock   uint64
	TotalPollMs float64
	// Sum of gaps between successive new-block observations, and how
	// many such gaps were measured. A gap can span several blocks if
	// the poll interval is slower than the chain.
	GapTotal time.Duration
	GapCount int
}

func (s stats) avgLatencyMs() float64 {
	ok := s.Polls - s.Errors
	if ok <= 0 {
		return 0
	}
	return s.TotalPollMs / float64(ok)
}

func (s stats) avgGap() time.Duration {
	if s.GapCount == 0 {
		return 0
	}
	return s.GapTotal / time.Duration(s.GapCount)
}

// watch polls until count polls have run (count <= 0 means run until ctx
// is cancelled). Each poll is one line on w; a failed poll is logged and
// watching continues, because a transient RPC error should not kill a
// long-running watcher.
func watch(ctx context.Context, client *rpcClient, interval time.Duration, count int, w io.Writer) stats {
	var st stats
	var lastBlock uint64
	var haveLast bool
	var lastNewAt time.Time

	for count <= 0 || st.Polls < count {
		if st.Polls > 0 {
			select {
			case <-ctx.Done():
				return st
			case <-time.After(interval):
			}
		}
		select {
		case <-ctx.Done():
			return st
		default:
		}

		now := time.Now()
		block, latency, err := client.blockNumber(ctx)
		st.Polls++
		if err != nil {
			// A cancelled context is a clean stop, not an RPC error.
			if ctx.Err() != nil {
				st.Polls--
				return st
			}
			st.Errors++
			fmt.Fprintf(w, "%s  error  latency=%s  %v\n",
				now.Format("15:04:05"), latency.Round(time.Millisecond), err)
			continue
		}
		st.TotalPollMs += float64(latency) / float64(time.Millisecond)
		if !haveLast {
			st.FirstBlock = block
		}
		st.LastBlock = block

		switch {
		case !haveLast:
			fmt.Fprintf(w, "%s  block=%d  latency=%s  (first poll)\n",
				now.Format("15:04:05"), block, latency.Round(time.Millisecond))
			lastNewAt = now
		case block > lastBlock:
			gap := now.Sub(lastNewAt)
			st.NewBlocks++
			st.BlocksSeen += block - lastBlock
			st.GapTotal += gap
			st.GapCount++
			fmt.Fprintf(w, "%s  block=%d  +%d  latency=%s  since_last_new=%s\n",
				now.Format("15:04:05"), block, block-lastBlock,
				latency.Round(time.Millisecond), gap.Round(time.Millisecond))
			lastNewAt = now
		case block == lastBlock:
			fmt.Fprintf(w, "%s  block=%d  (no new block)  latency=%s\n",
				now.Format("15:04:05"), block, latency.Round(time.Millisecond))
		default: // block < lastBlock: reorg or a load-balanced RPC behind the head
			fmt.Fprintf(w, "%s  block=%d  (head moved backwards from %d: reorg or lagging node)  latency=%s\n",
				now.Format("15:04:05"), block, lastBlock, latency.Round(time.Millisecond))
			lastNewAt = now
		}
		lastBlock = block
		haveLast = true
	}
	return st
}

func printSummary(w io.Writer, st stats) {
	fmt.Fprintf(w, "\nsummary: polls=%d errors=%d new_block_polls=%d blocks_advanced=%d first=%d last=%d avg_latency=%.0fms",
		st.Polls, st.Errors, st.NewBlocks, st.BlocksSeen, st.FirstBlock, st.LastBlock, st.avgLatencyMs())
	if st.GapCount > 0 {
		fmt.Fprintf(w, " avg_time_between_new_blocks=%s (observed at poll granularity)", st.avgGap().Round(time.Millisecond))
	}
	fmt.Fprintln(w)
}

func main() {
	rpcURL := flag.String("rpc", "https://ethereum-rpc.publicnode.com", "EVM JSON-RPC endpoint URL")
	interval := flag.Duration("interval", 2*time.Second, "time between polls (e.g. 500ms, 2s, 12s)")
	count := flag.Int("count", 0, "number of polls to run, then exit (0 = run until Ctrl-C)")
	timeout := flag.Duration("timeout", 10*time.Second, "per-request timeout")
	flag.Parse()

	if *interval <= 0 {
		fmt.Fprintln(os.Stderr, "--interval must be positive")
		os.Exit(2)
	}
	if *count < 0 {
		fmt.Fprintln(os.Stderr, "--count must be >= 0")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	fmt.Printf("watching %s every %s (Ctrl-C to stop)\n", *rpcURL, *interval)
	st := watch(ctx, newRPCClient(*rpcURL, *timeout), *interval, *count, os.Stdout)
	printSummary(os.Stdout, st)

	// Every poll failed: the endpoint is unusable, say so via exit code.
	if st.Polls > 0 && st.Errors == st.Polls {
		os.Exit(1)
	}
}
