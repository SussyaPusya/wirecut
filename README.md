# wirecut

wirecut is one static binary. It sits between a live client and a live upstream and applies a YAML rule to one message of a long-lived stream: WebSocket, gRPC, MQTT, or MQTT over WebSocket.

The interface CI uses is the binary. The container image is for when a binary alone is not enough.

## stdout

After `bind` succeeds, stdout is one line, the address that was opened:

```
addr=127.0.0.1:54321
```

On exit, stdout gains one line per rule, in file order:

```
rule=ws-third-504 fires=1
```

Those are the only stdout lines. Logs, `-print`, and errors go to stderr.

## Exit codes

| Code | When |
| --- | --- |
| 0 | The process received SIGINT or SIGTERM, waited out `-grace`, every `-expect` matched, and with `-strict` (the default) `oversize` and `skipped_qos2` are zero |
| 1 | An `-expect` count did not match, a strict counter is set, the address did not stay open after start, a second signal forced an exit, or a panic was recovered in `main` |
| 2 | Flags or YAML are invalid, cleartext on a non-loopback address is forbidden, MQTT was started without `-upstream`, or `tui` has no terminal |
| 3 | `bind` failed |

`-expect name=1` with zero fires exits 1. The process does not wait on its own: CI stops it with SIGTERM, or a test cancels the context.

## CI example

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol websocket \
  -rules testdata/rules/ws-third-504.yaml \
  -print none \
  -expect ws-third-504=1
```

CI reads `addr=` from stdout, points the fixture client at that address, sends SIGTERM when the scenario finishes, and waits for exit code 0.

The workflow runs this command once. It has no retry step:

```
go test -race -count=1 -timeout 180s ./...
```

`-count=1` disables the test cache. The package timeout is 180 seconds. The race detector links with cgo, so that job sets `CGO_ENABLED=1`. The release binary is built with `CGO_ENABLED=0`.

## Static binary

```
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o wirecut ./cmd/wirecut
```

## Container image

```
docker build -t wirecut .
```

The runtime base is `gcr.io/distroless/static:nonroot`. That image includes the root CA certificates. The user is `nonroot`. The entrypoint is `/wirecut`.

```
docker run --rm wirecut version
```

A scratch image has no root CAs. TLS to a public upstream from that image needs `-upstream-ca`. This image uses distroless so the public roots are already there.

## License

Apache-2.0. See [LICENSE](LICENSE).
