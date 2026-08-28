FROM golang:1.27-bookworm AS builder

WORKDIR /src

# go.sum is optional so the image builds before the first dependency is vendored.
COPY go.mod go.su[m] ./
RUN go mod download

COPY . .

ARG MAIN_PACKAGE=./cmd/server
ARG VERSION=dev
ARG REVISION=unknown

ENV CGO_ENABLED=0 \
    GOOS=linux

RUN go build \
      -trimpath \
      -ldflags="-s -w -X main.version=${VERSION} -X main.revision=${REVISION}" \
      -o /out/stateful-responses-server \
      "${MAIN_PACKAGE}"

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 65532 nonroot \
 && useradd --uid 65532 --gid 65532 --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin nonroot

COPY --from=builder /out/stateful-responses-server /usr/local/bin/stateful-responses-server

USER 65532:65532

EXPOSE 8080 9090

ARG VERSION=dev
ARG REVISION=unknown

LABEL org.opencontainers.image.title="stateful-responses-server" \
      org.opencontainers.image.description="Stateful OpenAI Responses API server over any OpenAI-compatible /v1/chat/completions upstream" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

ENTRYPOINT ["/usr/local/bin/stateful-responses-server"]
