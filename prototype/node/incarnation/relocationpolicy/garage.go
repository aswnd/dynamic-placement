package relocationpolicy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"sort"
	"time"

	"prototype/internal/activationtypes"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ObjectStore interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

type Snapshot struct {
	Version           int                `json:"version"`
	ObjectKind        string             `json:"object_kind"`
	ObjectID          uint64             `json:"object_id"`
	ObjectEpoch       uint64             `json:"object_epoch"`
	Revision          uint64             `json:"revision"`
	UpdatedAt         time.Time          `json:"updated_at"`
	Weights           map[string]float64 `json:"weights"`
	persistedRevision uint64
	uploadContext     context.Context
}

type Store struct {
	objects ObjectStore
	bucket  string
}

func NewStore(objects ObjectStore, bucket string) *Store {
	return &Store{objects: objects, bucket: bucket}
}

func (s *Store) Put(ctx context.Context, snapshot Snapshot) error {
	if s == nil || s.objects == nil {
		return status.Error(codes.FailedPrecondition, "relocation distribution object store is absent")
	}
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encode relocation distribution: %w", err)
	}
	digest := sha256.Sum256(encoded)
	key := fmt.Sprintf("relocation-distributions/%s/%d/%020d/%020d-%s.json",
		url.PathEscape(snapshot.ObjectKind), snapshot.ObjectID, snapshot.ObjectEpoch, snapshot.Revision,
		hex.EncodeToString(digest[:]))
	_, err = s.objects.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key), Body: bytes.NewReader(encoded),
		ContentType: aws.String("application/json"),
	})
	if err != nil {
		return relocationStoreUnavailable(ctx, "put relocation distribution", err)
	}
	return nil
}

func (s *Store) Latest(ctx context.Context, key activationtypes.Key, throughEpoch uint64) (Snapshot, bool, error) {
	if s == nil || s.objects == nil {
		return Snapshot{}, false, status.Error(codes.FailedPrecondition, "relocation distribution object store is absent")
	}
	prefix := fmt.Sprintf("relocation-distributions/%s/%d/", url.PathEscape(key.Kind), key.ID)
	var keys []string
	var continuationToken *string
	for {
		response, err := s.objects.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), ContinuationToken: continuationToken,
		})
		if err != nil {
			return Snapshot{}, false, relocationStoreUnavailable(ctx, "list relocation distributions", err)
		}
		for _, object := range response.Contents {
			if object.Key != nil {
				keys = append(keys, *object.Key)
			}
		}
		if !aws.ToBool(response.IsTruncated) {
			break
		}
		if response.NextContinuationToken == nil || *response.NextContinuationToken == "" {
			return Snapshot{}, false, fmt.Errorf("truncated relocation distribution listing has no continuation token")
		}
		continuationToken = response.NextContinuationToken
	}
	if len(keys) == 0 {
		return Snapshot{}, false, nil
	}
	sort.Strings(keys)
	for index := len(keys) - 1; index >= 0; index-- {
		response, err := s.objects.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(s.bucket), Key: aws.String(keys[index]),
		})
		if err != nil {
			return Snapshot{}, false, relocationStoreUnavailable(ctx, "get relocation distribution", err)
		}
		encoded, readErr := io.ReadAll(response.Body)
		response.Body.Close()
		if readErr != nil {
			return Snapshot{}, false, relocationStoreUnavailable(ctx, "read relocation distribution", readErr)
		}
		var snapshot Snapshot
		if err := json.Unmarshal(encoded, &snapshot); err != nil {
			return Snapshot{}, false, fmt.Errorf("decode relocation distribution: %w", err)
		}
		if snapshot.Version != 1 || snapshot.ObjectKind != key.Kind || snapshot.ObjectID != key.ID ||
			snapshot.ObjectEpoch == 0 || snapshot.ObjectEpoch > throughEpoch || snapshot.Weights == nil {
			continue
		}
		return snapshot, true, nil
	}
	return Snapshot{}, false, nil
}

func relocationStoreUnavailable(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Errorf(codes.Unavailable, "%s: %v", operation, err)
}
