# The worker needs ffmpeg, so it cannot use the distroless image.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY gen gen
COPY pkg pkg
COPY services/transcode-worker services/transcode-worker
WORKDIR /src/services/transcode-worker
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/transcode-worker

FROM alpine:3.22
RUN apk add --no-cache ffmpeg && adduser -D -u 65532 worker
COPY --from=build /out/app /app
USER worker
ENTRYPOINT ["/app"]
