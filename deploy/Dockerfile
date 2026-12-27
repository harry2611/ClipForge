# Build from the repo root: docker build -f deploy/Dockerfile --build-arg SERVICE=api-gateway .
FROM golang:1.27-alpine AS build
ARG SERVICE
WORKDIR /src
COPY gen gen
COPY pkg pkg
COPY services/${SERVICE} services/${SERVICE}
WORKDIR /src/services/${SERVICE}
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
