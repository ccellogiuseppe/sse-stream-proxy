# sse-stream-proxy

A small server-sent events relay. It forwards `text/event-stream` frames from
an upstream producer to any connected client and keeps a running tally of
events, bytes and stream durations.

## Why this exists

Event producers rarely report how many frames they emitted or how long a
client stayed attached. This proxy measures that without touching the source.

## Behaviour

- `--listen` and `--upstream` set the local socket and the source base URL.
- `--path` selects the proxied subtree; `/healthz` and `/_stats` stay local.
- Frames are copied line by line with a `bufio.Scanner`; an event is counted
  when its terminating blank line arrives.
- Clean endings are recorded as `complete`, dropped clients as `client_gone`,
  and read failures as `upstream_error`.
- `--quiet` only silences the startup line; counters keep working.
- A single line above 1 MiB aborts the stream rather than buffering forever.

## Usage

```sh
go run . --listen :8080 --upstream http://localhost:9000 --path /events
```

Point a client at `http://localhost:8080/events`, then read the counters:

```sh
curl -s http://localhost:8080/_stats
```

## Stats payload

- `streams`, `events`, `bytes` are lifetime totals since start.
- `uptime_ms` is wall time since the recorder was created.
- `recent` holds the last 25 finished streams with their path, status and
  `duration_ms`.

## Caveats

- One upstream connection per client; there is no fan-out or replay buffer.
- Counters are in memory and reset on restart.
- `id:` and `retry:` fields are passed through untouched.

## Tests

```sh
go test ./...
```
