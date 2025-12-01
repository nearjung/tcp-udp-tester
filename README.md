# TCP/UDP Connection Load Tester

This project is a TCP/UDP load testing tool with:

- Core engine (`internal/loadtester`)
- CLI runner (`cmd/cli`)
- GUI app using Fyne (`cmd/gui`)
- CSV/JSON export
- Latency measurement
- Reconnect logic
- RPS (requests per second) tracking
- Example benchmark scenarios

## Build

```bash
go build ./cmd/cli
go build ./cmd/gui
```

## Run CLI

```bash
go run ./cmd/cli \
  -proto=tcp \
  -host=127.0.0.1 \
  -port=9000 \
  -conn=200 \
  -msg="hello" \
  -interval=200 \
  -duration=30 \
  -csv=exports.csv \
  -json=exports.json
```

## Run GUI

```bash
go run ./cmd/gui
```

See the source files under `internal/loadtester`, `cmd/cli`, and `cmd/gui` for full details.
