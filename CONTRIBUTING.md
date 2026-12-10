# Contributing

Fork [github.com/SussyaPusya/wirecut](https://github.com/SussyaPusya/wirecut) and branch from `main`. One pull request is one slice: one behavior that can be checked on its own.

## Tests

Go 1.25.0, from `go 1.25.0` in `go.mod`. The workflow reads that file.

The `test` job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) sets `CGO_ENABLED=1`. The race detector links with cgo.

```
CGO_ENABLED=1 go test -race -count=1 -timeout 180s ./...
```

`-count=1` disables the test cache. The package timeout is 180 seconds.

The `static` job builds the release binary with `CGO_ENABLED=0`:

```
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o wirecut ./cmd/wirecut
```

The `image` job builds and runs the version command:

```
docker build -t wirecut:ci .
docker run --rm wirecut:ci version
```

## Out of scope

- general HTTP MITM
- HTTP/3
- session replay
