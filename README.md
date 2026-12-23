# block-watcher-go

Poll `eth_blockNumber` on an EVM JSON-RPC endpoint and watch new blocks
arrive, in **Go, standard library only**.

Each poll prints the head block, how many blocks it advanced since the
previous poll, the RPC latency of that poll, and the time since the last
new block was observed. A summary at the end reports poll/error counts,
total blocks advanced, average latency, and the average observed time
between new blocks.

## Usage

```console
$ go run . --rpc https://bsc-dataseed.binance.org --interval 1s --count 7
watching https://bsc-dataseed.binance.org every 1s (Ctrl-C to stop)
01:36:13  block=140937842  latency=843ms  (first poll)
01:36:15  block=140937844  +2  latency=85ms  since_last_new=1.843s
01:36:16  block=140937847  +3  latency=85ms  since_last_new=1.086s
01:36:17  block=140937849  +2  latency=85ms  since_last_new=1.085s
01:36:18  block=140937852  +3  latency=86ms  since_last_new=1.085s
01:36:19  block=140937854  +2  latency=96ms  since_last_new=1.087s
01:36:20  block=140937857  +3  latency=85ms  since_last_new=1.099s

summary: polls=7 errors=0 new_block_polls=6 blocks_advanced=15 first=140937842 last=140937857 avg_latency=195ms avg_time_between_new_blocks=1.214s (observed at poll granularity)
```

(Real run against the public BSC endpoint; BSC produces blocks faster
than the 1s poll interval, hence `+2`/`+3` per poll. Timestamps are
local time.)

Options:

- `--rpc URL` — endpoint (default `https://ethereum-rpc.publicnode.com`)
- `--interval 2s` — time between polls (default `2s`)
- `--count N` — stop after N polls (default `0` = run until Ctrl-C)
- `--timeout 10s` — per-request timeout

Behaviour worth knowing:

- A failed poll is logged and watching continues; the exit code is `1`
  only if *every* poll failed.
- If the head moves backwards (reorg, or a load-balanced RPC answering
  from a lagging node) that is printed explicitly instead of being
  counted as a new block.

## Build & test

```console
$ go build -o block-watcher-go .
$ go test ./...
$ go vet ./...
```

Tests use `httptest` mock RPC servers: new-block detection, no-new-block
polls, head moving backwards, an RPC error mid-watch, and context
cancellation.

## Limitations

- Polling, not subscriptions: no WebSocket `eth_subscribe`, so a new
  block is only seen at the next poll. `since_last_new` and the average
  gap are therefore accurate only to poll granularity — on Ethereum
  mainnet, poll well under the ~12s block time; on fast chains you will
  see several blocks per poll and cannot time individual blocks.
- Latency is the full HTTP round trip from this machine, including
  connection setup on the first poll (see the 843ms first line above);
  it is not the node's internal processing time.
- Public endpoints rate-limit: polling a shared public RPC every second
  for hours will eventually get you throttled. Use your own node or a
  keyed endpoint for long runs.

## License

MIT
