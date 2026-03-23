# Codex A2A Gateway

Minimal Go bootstrap for a single-node A2A gateway.

## Run Tests

```bash
go test ./...
```

## Start the Gateway

```bash
go run ./cmd/gateway
```

Environment variables:

- `LISTEN_ADDR` defaults to `:8080`
- `DATABASE_DSN` defaults to `file:gateway.db?cache=shared&_foreign_keys=on`
