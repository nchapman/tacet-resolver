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

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata xz && \
    adduser -D -u 10001 tacet

COPY --from=builder /out/tacet-resolver /usr/local/bin/tacet-resolver
COPY --from=builder /out/tacet-importer /usr/local/bin/tacet-importer

USER tacet
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/tacet-resolver"]
