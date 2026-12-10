# wirecut

wirecut is one binary for one long-lived stream. The client connects to wirecut. wirecut holds the connection to the upstream, and a YAML rule changes a message on that stream.

The protocol is `-protocol`. `websocket` is WebSocket on HTTP/1.1. `grpc` is gRPC on HTTP/2. `mqtt` is MQTT 3.1.1 and MQTT 5 on TCP. `mqtt-ws` is one MQTT packet inside one WebSocket binary message. Commands: `proxy`, `tui`, `check`, `ca`, `version`.

[Русский](README.ru.md)

## Examples

Go 1.25 (`go 1.25.0` in `go.mod`). The `static` job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) builds the release binary:

```
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o wirecut ./cmd/wirecut
```

`wirecut version` prints `wirecut 0.0.0`.

`-listen` and `-protocol` are required. `-listen` and `-upstream` are `host:port`, with no scheme. The port comes from the flag. Port `0` is allowed on `-listen`. After bind, the first stdout line is the address that opened. One run with port `0` printed:

```
addr=127.0.0.1:39275
```

Until shutdown, that is the only stdout line. Logs, `-print`, and errors go to stderr. `-print` defaults to `none`. On a terminal, logs are text. Otherwise they are json.

An empty `-upstream` is valid for `websocket` and `grpc`. `mqtt` and `mqtt-ws` exit 2 without `-upstream` (`mqtt requires -upstream`). MQTT dials the broker at `-upstream`.

SIGINT or SIGTERM stops the process. Shutdown waits up to `-grace` (default `5s`) for open streams, then writes one stdout line per rule, in file order:

```
rule=ws-third-504 fires=1
```

`-expect` repeats: `-expect name=count`. The comparison runs at exit. A name that was not loaded exits 2, before bind. A count that differs exits 1. The process keeps running until a signal stops it.

### WebSocket

The upstream in this example is a WebSocket server already listening on `127.0.0.1:9000`. [`testdata/rules/ws-third-504.yaml`](testdata/rules/ws-third-504.yaml) matches path `/feed`, direction `upstream_to_client`, index 3: delay `2s`, then close `1011` with reason `504`. Messages 1 and 2 reach the client.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol websocket \
  -rules testdata/rules/ws-third-504.yaml \
  -print none \
  -expect ws-third-504=1
```

The client opens `ws://` at the `addr=` line and path `/feed`. That path is what the upstream dial uses, until `-upstream-path` replaces it. When `-upstream-path` has no query, the client query is kept.

### gRPC

The upstream in this example is a gRPC server on `127.0.0.1:9000`, HTTP/2 without TLS. `-upstream-tls` defaults to off. [`testdata/rules/grpc-third-504.yaml`](testdata/rules/grpc-third-504.yaml) matches `demo.v1.Events` / `Watch`, the third `upstream_to_client` message, then trailers `UNAVAILABLE` and `grpc-message` `504`. The service is [`testdata/proto/events.proto`](testdata/proto/events.proto). The rule matches with no schema loaded. `-proto` is what makes `-print=messages` print protojson.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol grpc \
  -rules testdata/rules/grpc-third-504.yaml \
  -expect grpc-third-504=1
```

### MQTT

The client connects to wirecut. wirecut opens a second TCP connection to the broker. `-protocol mqtt` covers MQTT 3.1.1 and MQTT 5. There is no separate version flag. [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) matches the third PUBLISH of topic `devices/+/state` from client to broker: delay `2s`, drop, and inject QoS 0 on `devices/err` with body `{"error":"504"}`.

`127.0.0.1:1883` below is a broker that is already listening.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:1883 \
  -protocol mqtt \
  -rules testdata/rules/mqtt-third-504.yaml \
  -expect mqtt-third-504=1
```

### MQTT over WebSocket

`-protocol mqtt-ws`. WebSocket is the transport. One binary message carries one MQTT packet. `-upstream` is the broker's WebSocket `host:port`. The client path is forwarded the same way as WebSocket, including `-upstream-path`. The tests dial `/mqtt`.

`testdata/rules` has no file for this protocol. `match.protocol` is `mqtt-ws`. [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) is the `-protocol mqtt` rule.

Save the following as `mqtt-ws.yaml`. `wirecut check -rules mqtt-ws.yaml` exits 0.

```yaml
version: 1
rules:
  - name: mqttws-third-drop
    match:
      protocol: mqtt-ws
      topic: devices/+/state
      direction: client_to_upstream
      index: 3
    drop: true
```

`127.0.0.1:9001` below is the WebSocket port of a broker that is already listening.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9001 \
  -protocol mqtt-ws \
  -rules mqtt-ws.yaml \
  -expect mqttws-third-drop=1
```

### check

`check` reads the YAML and exits. It opens no port. Success is exit 0 and empty stdout.

```
wirecut check -rules testdata/rules/ws-third-504.yaml
```

Repeat `-rules` to concatenate files in flag order. Each file has `version: 1`. An unknown key exits 2. Files the command rejects are in [`testdata/rules/invalid/`](testdata/rules/invalid/).

### tui

`tui` takes the same flags as `proxy`. Stdout must be a terminal. Without a TTY the process exits 2 and prints `tui requires a terminal`. `proxy` runs with stdout redirected.

The screen lists streams and the messages of the selected stream. `j`/`k` or the arrow keys move. Enter or right selects a stream. Left or esc returns to the list. `q` or ctrl+c stops the process the same way SIGTERM does. Keys do not change a payload.

### ca

```
wirecut ca init [-home dir]
wirecut ca path [-home dir]
```

`init` creates `ca.pem` and `ca.key` when they are absent. The key mode is `0600`. The directory is `-home`, otherwise `WIRECUT_HOME`, otherwise `~/.wirecut`. stdout stays empty. stderr prints the `ca.pem` path and tells the operator to set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` and `SSL_CERT_FILE` to that PEM. The CA is left for the client to trust. wirecut does not install it into the system store.

`path` prints the `ca.pem` path on stdout and nothing else.

`proxy -tls=mitm` creates the same two files when they are absent. The default is `-tls=off`.

## Architecture

One process binds one address and speaks one protocol. `cmd/wirecut` handles SIGINT and SIGTERM. `internal/cli` parses the flags and starts that protocol's server.

`internal/rules` loads YAML `version: 1` and selects the first matching rule. The protocol pump applies the decision. Delay sleeps while that message is the head of its direction queue, so a later message in the same direction waits behind it. The decision is forward, drop, rewrite, duplicate, or close. On gRPC the ending action is `grpc_status` trailers. A rule may also inject one message. WebSocket ping and pong stay out of that queue. MQTT PINGREQ and QoS acknowledgements are written without waiting on a delayed PUBLISH.

`internal/ws` relays WebSocket on HTTP/1.1. With an empty `-upstream` it accepts the client and drops an unmatched client message. Inject and close are the replies that stub can send. `internal/grpcproxy` proxies one RPC on HTTP/2: cleartext h2c, or ALPN `h2` when `-tls` is set. The indexed unit is a length-prefixed message. `internal/mqtt` opens a second connection to `-upstream` and writes an unchanged packet as the original bytes. `-protocol mqtt` is that splice on TCP, for MQTT 3.1.1 and MQTT 5. `-protocol mqtt-ws` is the same codec on WebSocket: one binary message, one control packet. QoS 2 is forwarded as the original bytes. `close` sends DISCONNECT to the broker first, then to the client. On MQTT 5 that DISCONNECT carries a reason code.

`internal/proxy` accounts for message bytes, queue slots, and an inspector ring. `wirecut tui` reads the ring. The relay writes the ring and keeps moving. `internal/proto` compiles `-proto` and `-descriptor-set` at startup for `-print=messages` and for `rewrite.set`. Forwarding proceeds with no schema loaded. `internal/tlsx` stores the MITM CA as `ca.pem` and `ca.key` (mode `0600`). A leaf lasts 24 hours. The leaf name comes from SNI, or from `-advertise-name` when the client sends none.

The stable surface is the CLI. Tests import `internal/`.

## Exit codes

| Code | When |
| --- | --- |
| 0 | SIGINT or SIGTERM handled, shutdown finished within `-grace`, every `-expect` matched, and with `-strict` (default on) the oversize and skipped_qos2 counters are zero |
| 1 | an `-expect` missed, a strict counter is non-zero, a second signal forced the exit, or a panic was recovered |
| 2 | flags, YAML, cleartext listen off loopback, TLS configuration, MQTT without `-upstream`, or `tui` without a terminal |
| 3 | bind failed |

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md)

## License

Apache-2.0. The text is [LICENSE](LICENSE).
