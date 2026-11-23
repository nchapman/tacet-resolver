# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder

WORKDIR /src

RUN apk add --no-cache ca-certificates git

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/tacet-resolver ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/tacet-importer ./cmd/importer

# Minimal runtime image for the HTTP resolver service (no xz or importer binary).
FROM alpine:3.21 AS resolver

RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 tacet

COPY --from=builder /out/tacet-resolver /usr/local/bin/tacet-resolver

USER tacet
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/tacet-resolver"]

# Importer image with native multi-threaded xz for fast MusicBrainz dump ingestion.
FROM alpine:3.21 AS importer

RUN apk add --no-cache ca-certificates tzdata xz && \
    adduser -D -u 10001 tacet

COPY --from=builder /out/tacet-importer /usr/local/bin/tacet-importer

USER tacet

ENTRYPOINT ["/usr/local/bin/tacet-importer"]
