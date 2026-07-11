# ws-gateway-skeleton (Go)

A minimal **market-data gateway**: connect to an exchange WebSocket in Go, forward
every frame — length-prefixed — to a local consumer over a **Unix Domain Socket**.
Reconnects to the exchange with backoff; survives the consumer coming and going.

This is the *shape* of the real thing I run in production (Go gateway feeding Python
so the hot path never touches the GIL), stripped to the essentials — no batching,
no per-symbol buffers, no metrics. Just the architecture.

## Why a Go gateway in front of Python
Decoding a firehose of exchange frames in Python's event loop stalls everything.
Moving ingestion to a small Go process — and handing Python only clean, framed
messages over a UDS — keeps latency flat under load. The gateway is dumb on purpose:
connect, read, forward, reconnect.

## Frame format
`[4-byte big-endian length][payload]` — trivial to read from any language (see `consumer.py`).

## Run
```bash
go run .  -uds /tmp/gw.sock  -stream btcusdt@aggTrade      # terminal 1
python3 consumer.py /tmp/gw.sock                            # terminal 2
```

## Files
```
main.go       # UDS server + exchange WS client + reconnect loop
consumer.py   # example Python consumer (reads length-prefixed frames)
```

## Note
Sanitized skeleton. Production adds: many streams multiplexed, drop-oldest backpressure,
per-exchange reconnect policies, sequence/gap tracking, Prometheus metrics, and
graceful restart that doesn't wipe the shared socket.
