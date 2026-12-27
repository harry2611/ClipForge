// Package blob stores uploads in S3-compatible object storage.
package blob

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/harry2611/clipforge/pkg/s3x"
)

// ErrNoMultipart means the multipart upload was completed, aborted, or never existed.
var ErrNoMultipart = errors.New("multipart upload does not exist")

type Part struct {
	Number int32
	Size   int64
	etag   string
}

type Store struct {
	client  *s3.Client
	presign *s3.PresignClient
	bucket  string
}

// New reads credentials and region the standard AWS way. endpoint is empty for
// real S3. publicEndpoint is the address browsers use, which can differ from
// the one services use; it is part of the signature.
func New(ctx context.Context, bucket, endpoint, publicEndpoint string) (*Store, error) {
	client, err := s3x.NewClient(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	public, err := s3x.NewClient(ctx, publicEndpoint)
	if err != nil {
		return nil, err
	}
	return &Store{client: client, presign: s3.NewPresignClient(public), bucket: bucket}, nil
}

// EnsureBucket creates the bucket if needed and lets anyone read finished clips,
// but not source videos. It is for local use; deployed buckets are provisioned
// with the infrastructure.
func (s *Store) EnsureBucket(ctx context.Context) error {
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	if err != nil && code(err) != "BucketAlreadyOwnedByYou" {
		return err
	}
	policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",`+
		`"Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/clips/*"}]}`, s.bucket)
	_, err = s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: &s.bucket, Policy: &policy})
	return err
}

func (s *Store) CreateMultipart(ctx context.Context, key, contentType string) (string, error) {
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: &s.bucket, Key: &key, ContentType: &contentType,
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.UploadId), nil
}

// PresignPart returns a URL that accepts exactly size bytes for one part.
func (s *Store) PresignPart(ctx context.Context, key, id string, number int32, size int64, ttl time.Duration) (string, error) {
	req, err := s.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
		Bucket: &s.bucket, Key: &key, UploadId: &id, PartNumber: &number, ContentLength: &size,
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", err
	}
	return req.URL, nil
}

// PresignGet returns a URL that reads the object until ttl passes.
func (s *Store) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	req, err := s.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", err
	}
	return req.URL, nil
}

// Parts lists stored parts in order.
func (s *Store) Parts(ctx context.Context, key, id string) ([]Part, error) {
	var parts []Part
	pages := s3.NewListPartsPaginator(s.client, &s3.ListPartsInput{Bucket: &s.bucket, Key: &key, UploadId: &id})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, translate(err)
		}
		for _, p := range page.Parts {
			parts = append(parts, Part{Number: aws.ToInt32(p.PartNumber), Size: aws.ToInt64(p.Size), etag: aws.ToString(p.ETag)})
		}
	}
	return parts, nil
}

func (s *Store) CompleteMultipart(ctx context.Context, key, id string, parts []Part) error {
	done := make([]types.CompletedPart, len(parts))
	for i, p := range parts {
		done[i] = types.CompletedPart{PartNumber: aws.Int32(p.Number), ETag: aws.String(p.etag)}
	}
	_, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: &s.bucket, Key: &key, UploadId: &id, MultipartUpload: &types.CompletedMultipartUpload{Parts: done},
	})
	return translate(err)
}

// Size returns an object's length, or ok=false if there is no such object.
func (s *Store) Size(ctx context.Context, key string) (size int64, ok bool, err error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	if c := code(err); c == "NotFound" || c == "NoSuchKey" {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return aws.ToInt64(out.ContentLength), true, nil
}

// Remove deletes everything stored for an upload. The order matters: once the
// multipart upload is gone nothing can create the object any more, so deleting
// the object second leaves nothing behind.
func (s *Store) Remove(ctx context.Context, key, id string) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: &key, UploadId: &id})
	if err := translate(err); err != nil && !errors.Is(err, ErrNoMultipart) {
		return fmt.Errorf("abort multipart: %w", err)
	}
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key}); err != nil {
		return fmt.Errorf("delete object: %w", err)
	}
	return nil
}

func translate(err error) error {
	if code(err) == "NoSuchUpload" {
		return ErrNoMultipart
	}
	return err
}

func code(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}
