# Static wirecut image.
# The build disables cgo, trims local paths, and strips symbols.
# The runtime base is gcr.io/distroless/static, which ships the root CA
# bundle (ca-certificates, SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt).
# The process user is nonroot. The entrypoint is the wirecut binary.

FROM golang:1.25.0 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/wirecut ./cmd/wirecut

FROM gcr.io/distroless/static:nonroot

COPY --from=build /out/wirecut /wirecut

USER nonroot

ENTRYPOINT ["/wirecut"]
