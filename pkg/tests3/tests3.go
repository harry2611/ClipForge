// Package tests3 starts throwaway S3-compatible storage for integration tests.
package tests3

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// Image must match docker-compose.yml.
	Image     = "cgr.dev/chainguard/minio@sha256:c993248207127cc1e7d551822093bfc1c23b11b23fa27dea9b97544de95571b7"
	AccessKey = "dev"
	SecretKey = "devsecret123"
)

// New returns the endpoint URL of a server that is removed when t ends.
func New(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.Run(ctx, Image,
		testcontainers.WithCmd("server", "/data"),
		testcontainers.WithEnv(map[string]string{"MINIO_ROOT_USER": AccessKey, "MINIO_ROOT_PASSWORD": SecretKey}),
		testcontainers.WithTmpfs(map[string]string{"/data": "rw,mode=1777"}),
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/minio/health/ready").WithPort("9000/tcp")),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start minio: %v", err)
	}
	url, err := c.PortEndpoint(ctx, "9000/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	return url
}
