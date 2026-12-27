//go:build integration

package transcode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"

	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/s3x"
	"github.com/harry2611/clipforge/pkg/tests3"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/jobs"
)

func TestTranscode(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", tests3.AccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", tests3.SecretKey)
	t.Setenv("AWS_REGION", "us-east-1")
	ctx := context.Background()
	client, err := s3x.NewClient(ctx, tests3.New(t))
	if err != nil {
		t.Fatal(err)
	}
	bucket := aws.String("media")
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	tr := New(client, *bucket)

	// store makes a source with ffmpeg, or uses raw bytes, and returns a job for it.
	store := func(t *testing.T, contentType string, raw []byte, args ...string) *jobs.Job {
		t.Helper()
		if raw == nil {
			ext := map[string]string{"video/mp4": "mp4", "video/webm": "mkv"}[contentType]
			path := filepath.Join(t.TempDir(), "src."+ext)
			out, err := exec.Command("ffmpeg", append(append([]string{"-v", "error"}, args...), "-preset", "ultrafast", path)...).CombinedOutput()
			if err != nil {
				t.Fatalf("make source: %v %s", err, out)
			}
			if raw, err = os.ReadFile(path); err != nil {
				t.Fatal(err)
			}
		}
		id := uuid.New()
		key := "sources/" + id.String()
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: &key, Body: bytes.NewReader(raw)}); err != nil {
			t.Fatal(err)
		}
		return &jobs.Job{ClipID: id, Attempt: 1, Request: &eventsv1.ClipRequested{
			ClipId: id.String(), SourceKey: key, ContentType: contentType, StartMs: 2000, EndMs: 8000,
		}}
	}
	read := func(t *testing.T, key string) string {
		t.Helper()
		out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: &key})
		if err != nil {
			t.Fatal(err)
		}
		defer out.Body.Close() //nolint:errcheck // test
		b, err := io.ReadAll(out.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	video := func(size string) []string {
		return []string{"-f", "lavfi", "-i", "testsrc2=size=" + size + ":rate=30", "-t", "10"}
	}

	for _, tc := range []struct {
		name, contentType string
		args              []string
		small, large      string
	}{
		{"landscape with audio", "video/mp4", []string{"-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=30", "-f", "lavfi", "-i", "sine", "-t", "10"}, "640x360", "1280x720"},
		{"portrait, silent", "video/webm", video("720x1280"), "202x360", "406x720"},
		{"small source is not enlarged", "video/mp4", video("320x240"), "320x240", "320x240"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			j := store(t, tc.contentType, nil, tc.args...)
			prefix, err := tr.Work(ctx, j)
			if err != nil {
				t.Fatal(err)
			}
			pl := read(t, prefix+"/master.m3u8")
			if !strings.Contains(pl, "RESOLUTION="+tc.small) || !strings.Contains(pl, "RESOLUTION="+tc.large) {
				t.Fatalf("master playlist:\n%s", pl)
			}
			for _, r := range []string{"360p", "720p"} {
				var total, d float64
				for line := range strings.Lines(read(t, prefix+"/"+r+"/index.m3u8")) {
					if _, err := fmt.Sscanf(line, "#EXTINF:%f,", &d); err == nil {
						total += d
					}
				}
				if total < 5.8 || total > 6.2 {
					t.Errorf("%s lasts %.2fs, want 6s", r, total)
				}
			}
			if !strings.HasPrefix(read(t, prefix+"/poster.jpg"), "\xff\xd8") {
				t.Error("poster is not a JPEG")
			}
			if err := tr.Discard(ctx, j); err != nil {
				t.Fatal(err)
			}
			out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String(prefix)})
			if err != nil || len(out.Contents) != 0 {
				t.Fatalf("%d files left, %v", len(out.Contents), err)
			}
		})
	}

	t.Run("bad input fails for good", func(t *testing.T) {
		late := store(t, "video/mp4", nil, video("320x240")...)
		late.Request.StartMs, late.Request.EndMs = 6000, 12000
		for name, j := range map[string]*jobs.Job{
			"garbage":    store(t, "video/mp4", []byte("not a video")),
			"playlist":   store(t, "video/mp4", []byte("#EXTM3U\n#EXTINF:1,\nfile:///etc/passwd\n#EXT-X-ENDLIST\n")),
			"audio only": store(t, "video/mp4", nil, "-f", "lavfi", "-i", "sine", "-t", "10"),
			"past end":   late,
		} {
			_, err := tr.Work(ctx, j)
			if _, ok := errors.AsType[*jobs.PermanentError](err); !ok {
				t.Errorf("%s: %v", name, err)
			}
		}
	})

	t.Run("a missing source may be retried and does not leak its URL", func(t *testing.T) {
		j := store(t, "video/mp4", []byte("x"))
		j.Request.SourceKey = "sources/missing"
		_, err := tr.Work(ctx, j)
		if _, ok := errors.AsType[*jobs.PermanentError](err); err == nil || ok {
			t.Fatalf("got %v", err)
		}
		if strings.Contains(err.Error(), "X-Amz-Signature") {
			t.Fatalf("leaked a signed URL: %v", err)
		}
	})
}
