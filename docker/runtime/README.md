# Runtime Image

`Dockerfile.gateway` builds the lightweight runtime image used by the Docker-backed e2e test.

The image starts a small HTTP app server on port `8080` and implements the contract documented in `app-server-contract.md`.

## Build

```bash
docker build -f Dockerfile.gateway -t cli2a2a-runtime .
```

## Run

```bash
docker run --rm -p 8080:8080 cli2a2a-runtime
```

## Notes

- The image is intentionally minimal.
- The app server is test-focused and does not include management UI, auth, or routing.
- The gateway talks to it through the adapter in `internal/runtime/container_adapter.go`.
