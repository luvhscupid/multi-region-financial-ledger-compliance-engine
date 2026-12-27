package saga

import (
	"bytes"
	"context"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// Storage keeps receipts in S3. On one machine that is LocalStack, which speaks
// the same protocol, so only the address and the keys change for the real one.
type Storage struct {
	client *s3.Client
	bucket string
}

func NewStorage(url, bucket string, client *http.Client) *Storage {
	return &Storage{bucket: bucket, client: s3.New(s3.Options{
		Region:       "eu-central-1",
		BaseEndpoint: &url,
		UsePathStyle: true, // http://host/bucket/key, no DNS name per bucket
		HTTPClient:   client,
		// LocalStack accepts any keys. A real deployment takes them from its role.
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
		// The saga already retries, with a limit and a record of each try.
		RetryMaxAttempts:           1,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
	})}
}

func (s *Storage) Put(ctx context.Context, key, contentType string, body []byte, traceparent string) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: &key, ContentType: &contentType, Body: bytes.NewReader(body),
	}, s3.WithAPIOptions(smithyhttp.SetHeaderValue("traceparent", traceparent)))
	return err
}
