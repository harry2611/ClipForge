// Package transcode cuts a clip out of a source video and stores it as HLS.
package transcode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/jobs"
)

const (
	master    = "master.m3u8"
	sourceTTL = time.Hour
	// How far a clip may run past the end of the video, to allow for rounding
	// in the browser's idea of the duration.
	endTolerance = 500 * time.Millisecond
)

// Uploads are untrusted. Naming the container format stops ffmpeg from guessing
// one, such as a playlist, that would make it open other files or URLs.
var demuxers = map[string]string{
	"video/mp4": "mov", "video/quicktime": "mov", "video/webm": "matroska", "video/x-matroska": "matroska",
}

var contentTypes = map[string]string{
	".m3u8": "application/vnd.apple.mpegurl", ".ts": "video/mp2t", ".jpg": "image/jpeg",
}

type Transcoder struct {
	client  *s3.Client
	presign *s3.PresignClient
	bucket  string
}

func New(client *s3.Client, bucket string) *Transcoder {
	return &Transcoder{client: client, presign: s3.NewPresignClient(client), bucket: bucket}
}

// prefix is unique to an attempt, so a worker that lost its lease can never
// overwrite the files of the one that took over.
func prefix(j *jobs.Job) string { return fmt.Sprintf("clips/%s/%d", j.ClipID, j.Attempt) }

func (t *Transcoder) Work(ctx context.Context, j *jobs.Job) (string, error) {
	r := j.Request
	format, ok := demuxers[r.GetContentType()]
	if !ok {
		return "", &jobs.PermanentError{Reason: "unsupported video format", Err: errors.New(r.GetContentType())}
	}
	// ffmpeg reads the source over HTTP and seeks to the clip, so a short clip
	// does not download a 2 GB file.
	req, err := t.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &t.bucket, Key: aws.String(r.GetSourceKey())},
		s3.WithPresignExpires(sourceTTL))
	if err != nil {
		return "", fmt.Errorf("presign source: %w", err)
	}
	src := source{url: req.URL, format: format}

	start, end := time.Duration(r.GetStartMs())*time.Millisecond, time.Duration(r.GetEndMs())*time.Millisecond
	info, err := src.probe(ctx)
	if err != nil {
		return "", err
	}
	if !info.video {
		return "", &jobs.PermanentError{Reason: "the file has no video", Err: errors.New("no video stream")}
	}
	if info.duration > 0 && end > info.duration+endTolerance {
		return "", &jobs.PermanentError{Reason: "the clip runs past the end of the video", Err: fmt.Errorf("%v > %v", end, info.duration)}
	}

	dir, err := os.MkdirTemp("", "clip-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir) //nolint:errcheck // temporary files
	encodeCtx, span := telemetry.Span(ctx, "encode")
	err = src.hls(encodeCtx, dir, start, end-start, info.audio)
	span.End()
	if err != nil {
		return "", err
	}
	if _, err := run(ctx, "", "ffmpeg", "-nostdin", "-v", "error", "-i", filepath.Join(dir, "720p", "index.m3u8"),
		"-frames:v", "1", "-q:v", "4", filepath.Join(dir, "poster.jpg")); err != nil {
		return "", fmt.Errorf("poster: %w", err)
	}
	uploadCtx, span := telemetry.Span(ctx, "upload")
	err = t.upload(uploadCtx, dir, prefix(j))
	span.End()
	if err != nil {
		return "", fmt.Errorf("upload clip: %w", err)
	}
	return prefix(j), nil
}

func (t *Transcoder) Discard(ctx context.Context, j *jobs.Job) error {
	pages := s3.NewListObjectsV2Paginator(t.client, &s3.ListObjectsV2Input{Bucket: &t.bucket, Prefix: aws.String(prefix(j) + "/")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		var ids []types.ObjectIdentifier
		for _, o := range page.Contents {
			ids = append(ids, types.ObjectIdentifier{Key: o.Key})
		}
		if len(ids) == 0 {
			continue
		}
		out, err := t.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &t.bucket, Delete: &types.Delete{Objects: ids}})
		if err != nil {
			return err
		}
		if len(out.Errors) > 0 {
			return fmt.Errorf("delete %s: %s", aws.ToString(out.Errors[0].Key), aws.ToString(out.Errors[0].Message))
		}
	}
	return nil
}

func (t *Transcoder) upload(ctx context.Context, dir, prefix string) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close() //nolint:errcheck // read only
		_, err = t.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &t.bucket, Key: aws.String(prefix + "/" + filepath.ToSlash(rel)), Body: f,
			ContentType:  aws.String(contentTypes[filepath.Ext(path)]),
			CacheControl: aws.String("public, max-age=31536000, immutable"), // an attempt's files never change
		})
		return err
	})
}

type source struct{ url, format string }

func (s source) input() []string {
	return []string{"-protocol_whitelist", "http,https,tcp,tls", "-f", s.format, "-i", s.url}
}

type info struct {
	video, audio bool
	duration     time.Duration
}

func (s source) probe(ctx context.Context) (info, error) {
	out, err := run(ctx, s.url, "ffprobe", append([]string{"-v", "error", "-of", "json",
		"-show_entries", "format=duration:stream=codec_type"}, s.input()...)...)
	if err != nil {
		if strings.Contains(err.Error(), "Invalid data found") {
			return info{}, &jobs.PermanentError{Reason: "the file is not a valid video", Err: err}
		}
		return info{}, fmt.Errorf("probe: %w", err)
	}
	var raw struct {
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
		Streams []struct {
			Type string `json:"codec_type"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return info{}, fmt.Errorf("parse probe: %w", err)
	}
	var i info
	// Some files do not state a duration; then the end is not checked.
	if secs, err := strconv.ParseFloat(raw.Format.Duration, 64); err == nil {
		i.duration = time.Duration(secs * float64(time.Second))
	}
	for _, st := range raw.Streams {
		i.video = i.video || st.Type == "video"
		i.audio = i.audio || st.Type == "audio"
	}
	return i, nil
}

// hls writes a master playlist with 360p and 720p renditions. Both have
// keyframes at the same times, so players can switch between them, and neither
// is scaled above the source.
func (s source) hls(ctx context.Context, dir string, start, length time.Duration, audio bool) error {
	secs := func(d time.Duration) string { return strconv.FormatFloat(d.Seconds(), 'f', 3, 64) }
	args := append([]string{"-nostdin", "-v", "error", "-ss", secs(start), "-t", secs(length)}, s.input()...)
	args = append(args, "-filter_complex",
		`[0:v:0]split=2[a][b];[a]scale=-2:trunc(min(360\,ih)/2)*2[v0];[b]scale=-2:trunc(min(720\,ih)/2)*2[v1]`)
	streams := "v:0,name:360p v:1,name:720p"
	if audio {
		args = append(args, "-map", "[v0]", "-map", "0:a:0", "-map", "[v1]", "-map", "0:a:0", "-c:a", "aac", "-b:a", "128k", "-ac", "2")
		streams = "v:0,a:0,name:360p v:1,a:1,name:720p"
	} else {
		args = append(args, "-map", "[v0]", "-map", "[v1]")
	}
	args = append(args,
		"-c:v", "libx264", "-preset", "veryfast", "-profile:v", "main", "-pix_fmt", "yuv420p",
		"-b:v:0", "800k", "-maxrate:v:0", "1000k", "-bufsize:v:0", "1600k",
		"-b:v:1", "2800k", "-maxrate:v:1", "3500k", "-bufsize:v:1", "5600k",
		"-force_key_frames", "expr:gte(t,n_forced*4)", "-sc_threshold", "0",
		"-f", "hls", "-hls_time", "4", "-hls_playlist_type", "vod",
		"-hls_segment_filename", filepath.Join(dir, "%v", "seg_%03d.ts"),
		"-master_pl_name", master, "-var_stream_map", streams, filepath.Join(dir, "%v", "index.m3u8"))
	if _, err := run(ctx, s.url, "ffmpeg", args...); err != nil {
		return fmt.Errorf("transcode: %w", err)
	}
	return nil
}

// run returns stdout, or an error that includes the end of stderr. secret is a
// presigned URL to keep out of errors, which are logged and stored.
func run(ctx context.Context, secret, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = 5 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		msg := stderr.String()
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, "<source>")
		}
		if len(msg) > 2000 {
			msg = msg[len(msg)-2000:]
		}
		return nil, fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(msg))
	}
	return stdout.Bytes(), nil
}
