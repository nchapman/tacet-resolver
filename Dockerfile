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

# Importer image with native multi-threaded xz for fast MusicBrainz dump ingestion.
FROM alpine:3.21 AS importer

RUN apk add --no-cache ca-certificates tzdata xz && \
    adduser -D -u 10001 tacet

COPY --from=builder /out/tacet-importer /usr/local/bin/tacet-importer

USER tacet

ENTRYPOINT ["/usr/local/bin/tacet-importer"]

# Runtime image for the HTTP resolver service (default final stage).
# Includes tacet-importer and xz so scheduled sync jobs can run in-container.
FROM alpine:3.21 AS resolver

RUN apk add --no-cache ca-certificates tzdata xz && \
    adduser -D -u 10001 tacet

COPY --from=builder /out/tacet-resolver /usr/local/bin/tacet-resolver
COPY --from=builder /out/tacet-importer /usr/local/bin/tacet-importer

USER tacet
EXPOSE 8080

CMD ["/usr/local/bin/tacet-resolver"]
