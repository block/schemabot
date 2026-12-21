package awsdeploy

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeS3 answers the requests EnsureStateBucket makes and records them, as
// method and the bucket subresource they touch.
type fakeS3 struct {
	mu       sync.Mutex
	exists   bool
	failOnce string
	requests []string
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	call := r.Method
	switch {
	case r.URL.Query().Has("publicAccessBlock"):
		call += " publicAccessBlock"
	case r.URL.Query().Has("versioning"):
		call += " versioning"
	}
	f.requests = append(f.requests, call)
	if call == f.failOnce {
		f.failOnce = ""
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`<Error><Code>InternalError</Code><Message>try again</Message></Error>`))
		return
	}
	switch call {
	case "HEAD":
		if !f.exists {
			w.WriteHeader(http.StatusNotFound)
		}
	case "PUT":
		f.exists = true
	}
}

func fakeS3Client(t *testing.T, fake *fakeS3) *s3.Client {
	t.Helper()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return s3.New(s3.Options{
		Region:           "us-west-2",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      credentials.NewStaticCredentialsProvider("key", "secret", ""),
		RetryMaxAttempts: 1,
	})
}

// A new state bucket is created, then made private and versioned.
func TestEnsureStateBucketCreatesAProtectedBucket(t *testing.T) {
	fake := &fakeS3{}
	created, err := EnsureStateBucket(t.Context(), fakeS3Client(t, fake), "schemabot-tfstate", "us-west-2")
	require.NoError(t, err)
	assert.True(t, created)
	assert.Equal(t, []string{"HEAD", "PUT", "PUT publicAccessBlock", "PUT versioning"}, fake.requests)
}

// A bucket that already exists, whether from an earlier create or one that
// stopped before it finished setting the bucket up, gets the same protections
// before its state is trusted to it.
func TestEnsureStateBucketProtectsABucketItFinds(t *testing.T) {
	fake := &fakeS3{exists: true}
	created, err := EnsureStateBucket(t.Context(), fakeS3Client(t, fake), "schemabot-tfstate", "us-west-2")
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, []string{"HEAD", "PUT publicAccessBlock", "PUT versioning"}, fake.requests)
}

// A create that fails to turn on versioning does not leave the bucket
// unversioned: the next one turns it on.
func TestEnsureStateBucketFinishesAnEarlierSetup(t *testing.T) {
	fake := &fakeS3{failOnce: "PUT versioning"}
	client := fakeS3Client(t, fake)
	created, err := EnsureStateBucket(t.Context(), client, "schemabot-tfstate", "us-west-2")
	require.ErrorContains(t, err, "turn on versioning for state bucket schemabot-tfstate")
	assert.True(t, created)

	fake.requests = nil
	created, err = EnsureStateBucket(t.Context(), client, "schemabot-tfstate", "us-west-2")
	require.NoError(t, err)
	assert.False(t, created)
	assert.Contains(t, fake.requests, "PUT versioning")
}

// The shop sample marker is written once the sample loads, read by the next
// create so it does not load the sample twice, and cleared by destroy.
func TestSeedMarker(t *testing.T) {
	fake := &fakeS3{}
	client := fakeS3Client(t, fake)

	seeded, err := Seeded(t.Context(), client, "schemabot-tfstate", "schemabot")
	require.NoError(t, err)
	assert.False(t, seeded)

	require.NoError(t, MarkSeeded(t.Context(), client, "schemabot-tfstate", "schemabot"))
	seeded, err = Seeded(t.Context(), client, "schemabot-tfstate", "schemabot")
	require.NoError(t, err)
	assert.True(t, seeded)

	require.NoError(t, ClearSeeded(t.Context(), client, "schemabot-tfstate", "schemabot"))
	assert.Equal(t, []string{"HEAD", "PUT", "HEAD", "DELETE"}, fake.requests)
}
